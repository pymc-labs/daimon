"""Pydantic domain types returned at the store boundary.

Callers of stores never see SQLAlchemy ORM instances — stores convert rows to
these models before returning (`Row.model_validate(orm, from_attributes=True)`).
"""

from __future__ import annotations

import enum
import json
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, Final, Literal, cast

from anthropic.types.beta import BetaManagedAgentsSystemContentBlockParam
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon.core.mcp_server_url import valid_door_url
from daimon.core.ops_catalog import OpsArea, OpsCode, OpsSeverity
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.support_rows import SupportEscalationRow as SupportEscalationRow
from daimon.core.windows import BudgetWindow as BudgetWindow
from mux.contracts.config import DEFAULT_BACKEND, CapabilityRequirement, ThreadMode
from mux.contracts.ids import PROVIDERS, Provider, Scope, SkillRef
from mux.contracts.profile import Capability, Effort
from mux.contracts.resources import (
    Agent,
    AgentSpec,
    Environment,
    EnvironmentSpec,
    ResourceBinding,
    WorkspaceSource,
)
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    field_validator,
    model_validator,
)

# NOTE: Adding a platform requires updating this Literal AND the DB column
# (currently untyped Text). If mismatched, Pydantic model_validate raises
# ValidationError on read — keep in sync. "web" is a principal platform only
# (people who sign in to the web app with no chat account); it has no chat
# conversations, so `ChatPlatform` below leaves it out.
Platform = Literal["discord", "cli", "slack", "teams", "web"]
# Platforms whose turns run in a conversation and carry a turn origin.
ChatPlatform = Literal["discord", "slack", "teams"]
CHAT_PLATFORMS: tuple[ChatPlatform, ...] = ("discord", "slack", "teams")

# Session-continuity vocabularies. Same contract as `Platform` above: the
# columns are untyped Text, so a value outside the Literal raises on read.
# `transfer_kind` says how much of a task survived a session replacement;
# a preparation's `stage` is its resume point.
TransferKind = Literal["full", "transcript", "history"]
PreparationStage = Literal["decided", "checkpointed", "uploaded", "created", "completed", "failed"]
PreparationFailureKind = Literal["skill_unavailable"]
# What the caller answered about uncommitted repository changes: carry them
# into the successor's working files, or leave them in the old checkout.
UnsavedWorkChoice = Literal["copy", "leave"]
ContinuationReason = Literal[
    "task_handoff",
    "private_input_applied",
    "timer",
    "github_access_ready",
    "watch_fired",
    "job_finished",
    "watch_report",
    "confirmed_call",
]
#: Where a watch reports each fire.
WatchDelivery = Literal["thread", "dm", "new_thread"]
ContinuationStatus = Literal["pending", "claimed", "delivered", "skipped", "cancelled"]
UserSkillSource = Literal["repo", "upload"]


class Role(enum.StrEnum):
    ADMIN = "admin"
    USER = "user"


class AccountRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    role: Role
    created_at: datetime
    platform_role_ids: tuple[str, ...] = ()


class AccountIdentityRow(BaseModel):
    """Full account identity from a three-table JOIN (accounts→tenants→platform_principals).

    Not from_attributes — this is a column-tuple result, not a single ORM instance.
    """

    model_config = ConfigDict(frozen=True)  # no from_attributes — column-tuple JOIN

    account_id: uuid.UUID
    tenant_id: uuid.UUID
    role: Role
    platform: str
    external_id: str  # tenant.external_id — guild snowflake for discord
    platform_user_id: (
        str | None
    )  # platform_principals.external_id (LEFT JOIN on tenant's platform; null when none)
    # accounts.platform_role_ids as of the account's last chat turn.
    platform_role_ids: tuple[str, ...] = ()
    # platform_principals.foreign_home_id: the principal was verified to belong to another
    # organisation (sticky), so it is a client on every call, even with no running turn.
    foreign_home_id: str | None = None


class SkillSizeRow(BaseModel):
    """One source skill version's measured bundle."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    skill_id: str
    version: str
    name: str
    total_bytes: int
    largest_file_bytes: int
    file_count: int
    text_only: bool
    manifest_bytes: int | None = None
    """The SKILL.md's bytes; -1: not text; None: measured before they were kept, or unreadable."""


class SkillCopyRow(BaseModel):
    """A source skill version's copy in one provider project."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    provider: str
    account_scope_id: str
    skill_id: str
    version: str
    copy_id: str
    copy_version: str


class WorkspaceMoveMapRow(BaseModel):
    """One resource copied to another Anthropic workspace, old ID to new."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    kind: str
    old_id: str
    new_id: str
    source_version: str | None


class ChannelSkillRow(BaseModel):
    """One extra skill a channel's sessions run with, at the version it was added at."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    platform: str
    channel_id: str
    skill_id: str
    version: str
    name: str
    owner_agent_name: str | None
    """The agent the skill was uploaded to, or None for a workspace library skill."""
    added_by_account_id: uuid.UUID | None
    added_at: datetime


class CliPrincipalRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    os_user: str
    account_id: uuid.UUID
    created_at: datetime


class PlatformPrincipalRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: Platform
    external_id: str
    account_id: uuid.UUID
    created_at: datetime
    active_agent_name: str | None = None
    foreign_home_id: str | None = None


class PrincipalLinkRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    cli_principal_id: uuid.UUID
    platform_principal_id: uuid.UUID
    linked_at: datetime


FundingMode = Literal["prepaid", "operator_funded"]


class TenantRow(BaseModel):
    """Canonical per-tenant identity + lifecycle row. Returned by stores.tenants.get_tenant.

    platform/external_id carry the folded workspace identity; provision_status/archived_at
    carry the tenant lifecycle.
    """

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    platform: str  # "discord" | "cli"
    external_id: str  # = folded workspace_id
    provision_status: str  # "ready" | "pending" | "failed"
    funding_mode: FundingMode = "prepaid"
    turn_cap: int | None = None
    last_reconcile_error: str | None = None
    archived_at: datetime | None = None
    retired_at: datetime | None = None
    registered_at: datetime
    created_at: datetime


class UserConfigRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    account_id: uuid.UUID
    agent_name: str | None
    environment_name: str | None


@dataclass(frozen=True)
class TenantDependentCounts:
    """Per-table dependent-row counts for a single tenant.

    Used by delete_tenant to give callers a blast-radius preview before
    confirming a cascade delete.
    """

    routines: int
    usage_events: int
    payment_events: int
    tenant_ledger: int
    tenant_user_caps: int
    agent_files: int
    agent_github_grants: int
    tenant_config: int
    channel_config: int

    @property
    def total(self) -> int:
        return (
            self.routines
            + self.usage_events
            + self.payment_events
            + self.tenant_ledger
            + self.tenant_user_caps
            + self.agent_files
            + self.agent_github_grants
            + self.tenant_config
            + self.channel_config
        )


CatchUpPolicy = Literal["skip", "run-once"]


RoutineDestinationKind = Literal["channel", "thread", "dm"]
RoutineDeliveryStatus = Literal["pending", "claimed", "delivered", "skipped"]


@dataclass(frozen=True)
class SandboxPin:
    """The agent version and environment revision an admin's routine opt-in covers."""

    agent_id: str
    agent_version: int
    environment_id: str
    #: Environments are edited in place; their `updated_at` is their revision.
    environment_updated_at: datetime
    #: The provider the routine ran on when opted in; another needs a new opt-in.
    provider: str = DEFAULT_BACKEND


@dataclass(frozen=True)
class AgentSandboxPin:
    """An operator's agent-level opt-in: the agent and the environment, never a version."""

    agent_id: str
    #: The environment's `daimon` name, resolved at each fire; edits to it are not drift.
    environment_name: str
    #: The provider the agent ran on when opted in; another needs a new opt-in.
    provider: str = DEFAULT_BACKEND


AnySandboxPin = SandboxPin | AgentSandboxPin
"""What a `routine_sandbox_tools` On covers at the routine or the agent tier."""

SANDBOX_KEY: Final = "routine_sandbox_tools"
PinnedTier = Literal["agent", "routine"]
_AGENT_PIN: Final = TypeAdapter(AgentSandboxPin)
_ROUTINE_PIN: Final = TypeAdapter(SandboxPin)


def pin_json(pin: AnySandboxPin) -> dict[str, JsonValue]:
    """A pin as its feature value and the change record keep it; Anthropic is unnamed,
    as in every pin stored before others existed."""
    data: dict[str, JsonValue] = (
        _AGENT_PIN.dump_python(pin, mode="json")
        if isinstance(pin, AgentSandboxPin)
        else _ROUTINE_PIN.dump_python(pin, mode="json")
    )
    if data.get("provider") == DEFAULT_BACKEND:
        del data["provider"]
    return data


def stored_pin(row: FeatureValueRow) -> AnySandboxPin | None:
    """The pin an agent's or a routine's `routine_sandbox_tools` row keeps; None without one."""
    if row.pin is None:
        return None
    if row.tier == "agent":
        return _AGENT_PIN.validate_python(row.pin)
    return _ROUTINE_PIN.validate_python(row.pin)


class RoutineRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    created_by_user_id: str | None
    agent_id: str
    agent_name: str
    #: A title people gave it; null until then.
    name: str | None = None
    cron_expr: str
    timezone: str
    trigger_message: str
    enabled: bool
    catch_up_policy: CatchUpPolicy = "skip"
    last_skipped_from: datetime | None = None
    last_skipped_until: datetime | None = None
    last_skip_reason: Literal["stale", "in_flight"] | None = None
    next_fire_at: datetime | None
    last_fired_at: datetime | None
    source_routine_id: uuid.UUID | None = None
    seeded_after: datetime | None = None
    last_fired_slot: datetime | None = None
    last_finished_at: datetime | None = None
    handback_paused_at: datetime | None = None
    handback_enabled: bool | None = None
    handback_next_fire_at: datetime | None = None
    last_finished_claim_at: datetime | None = None
    last_error: str | None
    #: What the latest finished run reported kept it from its task (`report_routine_problem`).
    last_problem: str | None = None
    last_result_tail: str | None
    destination_kind: RoutineDestinationKind | None = None
    destination_id: str | None = None
    private: bool = False
    #: This save transferred a private job to another owner and made it shared.
    became_shared_because_owner_changed: bool = False
    delivery_status: RoutineDeliveryStatus | None = None
    delivery_note: str | None = None
    delivery_payload: str | None = None
    delivery_hold: dict[str, Any] | None = None
    delivery_lease_owner: str | None = None
    delivery_lease_expires_at: datetime | None = None
    delivered_at: datetime | None = None
    channel_id: str | None = None
    made_in_channel_id: str | None = None
    source_provenance_known: bool = False
    source_channel_id: str | None = None
    source_thread_id: str | None = None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class SessionPlace:
    """Where a live session runs, recorded when it is made: the platform, the room (a
    thread's parent, or a DM), the thread, and whether the platform called the thread
    public. Work outside a turn reads it to find the session's Space."""

    platform: str
    channel_id: str | None
    thread_id: str | None = None
    public_thread: bool = False

    def columns(self) -> dict[str, object]:
        return {
            "origin_platform": self.platform,
            "origin_channel_id": self.channel_id,
            "origin_thread_id": self.thread_id,
            "public_thread": self.public_thread,
        }


class ThreadSessionRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: str
    thread_id: str
    account_id: uuid.UUID | None
    ma_session_id: str
    ma_agent_id: str | None = None
    channel_id: str | None = None
    budget_channel_id: str | None = None
    seal_ids: tuple[str, ...] | None = None
    watermark_message_id: str | None
    delivered_answer_chunk_ids: tuple[str, ...] | None = None
    status: str
    created_at: datetime
    updated_at: datetime
    active_turn_owner_key: int | None = None
    active_turn_message_id: str | None = None
    active_turn_started_at: datetime | None = None
    active_turn_channel_id: str | None = None
    active_turn_deadline: datetime | None = None
    model_marks: list[str] | None = None
    # The configuration the MA session froze at create time. NULL on rows
    # written before continuity existed — callers read that as "unknown".
    effective_config: SessionSnapshot | None = None
    identity_fingerprint: str | None = None
    mutable_fingerprint: str | None = None
    predecessor_id: uuid.UUID | None = None
    replaced_by_id: uuid.UUID | None = None
    transfer_file_id: str | None = None
    transfer_kind: TransferKind | None = None
    fresh_start_requested_at: datetime | None = None
    # The caller's answer to the uncommitted-work question, waiting for the
    # replacement it governs. None means unanswered, which reads as the
    # default: capture the changes.
    pending_unsaved_work: UnsavedWorkChoice | None = None
    # Where the session runs (`SessionPlace`); NULL on sessions made before it was kept.
    origin_platform: str | None = None
    origin_channel_id: str | None = None
    origin_thread_id: str | None = None
    public_thread: bool = False

    @property
    def place(self) -> SessionPlace | None:
        """Where the session runs, or None for a session made before it was recorded."""
        if self.origin_platform is None:
            return None
        return SessionPlace(
            self.origin_platform, self.origin_channel_id, self.origin_thread_id, self.public_thread
        )


class TurnCardIntentRow(BaseModel):
    """Persisted intent for a turn's initial status card."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: str
    thread_id: str
    turn_token: uuid.UUID
    channel_id: str | None
    message_id: str | None
    owner_key: int | None = None
    status: Literal["prepared", "posted", "retired", "unrecoverable"]
    recovery_failures: int = 0
    created_at: datetime
    updated_at: datetime


class SessionPreparationRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    mapping_id: uuid.UUID
    target_fingerprint: str
    stage: PreparationStage
    transfer_file_id: str | None
    transfer_kind: TransferKind | None
    new_mapping_id: uuid.UUID | None
    failure_reason: str | None
    failure_kind: PreparationFailureKind | None
    attempts: int
    created_at: datetime
    updated_at: datetime


class TaskContinuationRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    attended: bool = False
    platform: str
    thread_id: str
    parent_channel_id: str
    requester_account_id: uuid.UUID
    requester_external_user_id: str
    target_ma_agent_id: str
    target_name: str
    requested_work: str | None
    source_space_binding: str | None = None
    reason: ContinuationReason
    status: ContinuationStatus
    skip_reason: str | None
    idempotency_key: uuid.UUID
    created_at: datetime
    claimed_at: datetime | None
    delivered_at: datetime | None
    available_at: datetime | None = None
    lease_owner: str | None = None
    lease_expires_at: datetime | None = None
    started_at: datetime | None = None
    attempts: int = 0


class AgentMcpCredentialRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    mcp_server_url: str
    encrypted_token: bytes
    created_at: datetime
    updated_at: datetime


class SlackBotTokenRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    team_id: str
    encrypted_token: bytes
    created_at: datetime
    updated_at: datetime
    expires_at: datetime | None = None
    refresh_token: bytes | None = None


class TeamsInstallationRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    team_id: str
    group_id: str
    name: str | None = None


class TeamsChannelSubscriptionRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    channel_id: str
    team_id: str
    group_id: str
    channel_type: str
    channel_name: str | None
    team_name: str | None
    bot_name: str | None
    service_url: str | None
    subscription_id: str
    client_state_sha256: bytes
    expires_at: datetime
    last_message_id: str | None
    last_message_at: datetime | None


class TeamsMessageAdmissionRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    channel_id: str
    message_id: str
    conversation_id: str
    user_id: str | None
    owner_key: int
    handled: bool
    message: dict[str, JsonValue] | None
    notice_sent: bool
    sent_at: datetime
    created_at: datetime


class SlackUserTokenRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    team_id: str
    slack_user_id: str
    encrypted_token: bytes
    scopes: str
    created_at: datetime
    updated_at: datetime
    expires_at: datetime | None = None
    encrypted_refresh_token: bytes | None = None


class MicrosoftUserTokenRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    user_id: str
    encrypted_refresh_token: bytes
    scopes: str
    created_at: datetime
    updated_at: datetime


ConnectorRefreshOwner = Literal["ma", "daimon"]
"""Who refreshes one connector grant: the Managed Agents vault, or Daimon's store."""


class ConnectorTokenRow(BaseModel):
    """One stored connector grant, ciphertext only; `account_id` None means agent-wide."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: uuid.UUID
    server_url: str
    access_token_encrypted: bytes
    refresh_token_encrypted: bytes | None
    token_endpoint: str
    client_id: str
    client_secret_encrypted: bytes | None
    token_endpoint_auth_method: Literal["none", "client_secret_basic", "client_secret_post"]
    scope: str | None
    resource: str | None
    expires_at: datetime | None
    refresh_owner: ConnectorRefreshOwner
    refresh_started_at: datetime | None
    created_at: datetime
    updated_at: datetime


class MicrosoftSignInRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    state: str
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    user_id: str
    code_verifier: str
    expires_at: datetime
    created_at: datetime


class SlackTurnContextRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    channel_id: str
    thread_ts: str
    started_at: datetime


class AgentGoogleBindingRow(BaseModel):
    """Pydantic row for AgentGoogleBinding.

    `scopes` is a tuple (not list) so the frozen model stays hashable.
    """

    model_config = ConfigDict(from_attributes=True, frozen=True)

    agent_id: uuid.UUID
    email: str
    scopes: tuple[str, ...]
    created_at: datetime
    updated_at: datetime


class UsageEventRow(BaseModel):
    """Per-turn usage event row. BILL-01."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    occurred_at: datetime
    platform_user_id: str | None
    managed_session_id: str
    model: str
    input_tokens: int
    output_tokens: int
    cache_read_input_tokens: int
    cache_creation_input_tokens: int
    event_id: str
    observation_revision: int | None = None
    channel_id: str | None = None
    agent_id: str | None = None
    settled_usd: Decimal | None = None


BudgetOnLimit = Literal["stop", "alert"]
"""What a channel budget does at its limit: refuse new turns, or only alert."""


class ChannelBudgetRow(BaseModel):
    """One channel's spend limit. `window` bounds which debits count (see `ChannelBudget`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: str
    channel_id: str
    limit_usd: Decimal
    window: BudgetWindow
    starts_at: datetime | None
    ends_at: datetime | None
    set_by_account_id: uuid.UUID | None
    created_at: datetime
    updated_at: datetime
    exhausted_notice_key: str | None = None
    on_limit: BudgetOnLimit = "stop"
    alert_channel_id: str | None = None
    alert_window_key: str | None = None
    alert_level: int = 0


ChangeSurface = Literal["web", "chat", "panel", "cli", "system"]
"""Where a channel change was made: the web app, a chat tool, a platform panel, the CLI, or
Daimon itself (an opt-in a routine edit or a changed agent no longer covers)."""
ChannelSetting = str
"""What a change record names: a legacy channel setting, a `thread_*` setting or any feature key.
The `thread_*` settings are a thread's own, recorded under its channel with the thread id in the
values. Open on purpose: a feature write records its registry key."""


class ChannelChangeRow(BaseModel):
    """One recorded change to a channel setting; `before` and `after` are JSON values."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: int
    tenant_id: uuid.UUID
    platform: str
    channel_id: str
    setting: ChannelSetting
    before: JsonValue
    after: JsonValue
    actor_account_id: uuid.UUID | None
    surface: ChangeSurface
    at: datetime


class ChannelNameRow(BaseModel):
    """What a platform last called one channel, and where it sits."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    platform: str
    channel_id: str
    name: str
    kind: str | None = None
    parent_id: str | None = None
    parent_name: str | None = None
    last_seen_at: datetime | None = None
    archived: bool | None = None
    status: Literal["named", "gone", "direct"] = "named"
    """Whether the platform still has it; a gone or direct row may hold an empty name."""


AllowanceSubjectKind = Literal["person", "group", "invite"]
AllowanceWindow = Literal["month", "total"]


class SpendAllowanceRow(BaseModel):
    """One spend allowance: a per-person limit in billed dollars (see `SpendAllowance`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    subject_kind: AllowanceSubjectKind
    subject_id: str
    agent_id: str | None
    amount_usd: Decimal
    window: AllowanceWindow
    starts_at: datetime
    expires_at: datetime | None
    created_by_account_id: uuid.UUID | None
    created_at: datetime
    is_cap: bool = False
    """A monthly ceiling that holds on top of the governing allowance (see `SpendAllowance`)."""


class PaymentEventRow(BaseModel):
    """Stripe webhook dedup row. id = stripe event id (text). BILL-01."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: str
    tenant_id: uuid.UUID
    amount_usd: Decimal
    source: str
    credited_at: datetime | None
    occurred_at: datetime


class PendingPaymentClawbackRow(BaseModel):
    """Verified Stripe clawback waiting for its original payment credit."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    event_id: str
    payment_intent: str
    event_type: str
    target_amount_usd: Decimal | None
    received_at: datetime


LedgerEstimate = Literal["cache_writes_unreported"]
"""How a debit priced from incomplete provider counts was reached (`tenant_ledger.estimate`).

`cache_writes_unreported`: the tariff bills cache writes but the meter has no
write count (OpenAI Agents API turns), so the turn is priced as writing none.
Column is Text + CHECK; keep this literal closed with it.
"""


class TenantLedgerRow(BaseModel):
    """Append-only ledger row. Balance = SUM(delta_usd). TOPUP-01."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    delta_usd: Decimal
    reason: str
    idempotency_key: str
    payment_event_id: str | None
    payment_intent: str | None
    occurred_at: datetime
    channel_id: str | None = None
    estimate: LedgerEstimate | None = None
    actor_account_id: uuid.UUID | None = None


# `credit` codes add credit that never expires; `timed` codes add credit that
# exists only inside their credit window. Column is Text + CHECK.
PromoCodeKind = Literal["credit", "timed"]


class PromoCodeRow(BaseModel):
    """A promo code as operators see it. The code hash never leaves the store."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    note: str | None
    amount_usd: Decimal
    kind: PromoCodeKind
    credit_starts_at: datetime | None
    credit_ends_at: datetime | None
    redeem_starts_at: datetime | None
    redeem_ends_at: datetime | None
    max_redemptions: int | None
    redeemed_count: int
    created_at: datetime
    revoked_at: datetime | None
    channel_cap_usd: Decimal | None = None
    """Set on a channel code: members redeem it into their channel, up to this much each."""


class PromoRedemptionRow(BaseModel):
    """One tenant's redemption of a promo code, with the tenant's platform identity."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    promo_code_id: uuid.UUID
    tenant_id: uuid.UUID
    tenant_platform: Platform
    tenant_external_id: str
    redeemed_by_account_id: uuid.UUID | None
    redeemed_at: datetime
    granted_at: datetime | None
    expired_at: datetime | None
    expired_usd: Decimal | None
    channel_id: str | None = None
    """The channel a channel code credited; None for a server-wide redemption."""


class TimedPromoGrantRow(BaseModel):
    """A timed code's redemption joined with the code's amount and credit window."""

    model_config = ConfigDict(frozen=True)

    redemption_id: uuid.UUID
    promo_code_id: uuid.UUID
    tenant_id: uuid.UUID
    amount_usd: Decimal
    credit_starts_at: datetime
    credit_ends_at: datetime
    granted_at: datetime | None
    expired_at: datetime | None
    expired_usd: Decimal | None


class SeededSkillRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    name: str
    content_hash: str
    anthropic_id: str
    updated_at: datetime


class UserSkillRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    principal_id: uuid.UUID
    agent_name: str
    name: str
    source_repo_url: str
    source_repo_branch: str
    source_path: str
    content_hash: str
    anthropic_id: str | None
    anthropic_latest_version: str | None
    source: UserSkillSource = "repo"
    origin: str = ""
    added_by_account_id: uuid.UUID | None = None
    updated_at: datetime


class AgentFileRow(BaseModel):
    """Pydantic row for AgentFile."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    key: str
    # repr=False: the value is a decrypted agent key; keep it out of reprs,
    # logs and error-tracker frame dumps.
    content: str = Field(repr=False)
    created_by_account_id: uuid.UUID | None = None
    last_set_by_account_id: uuid.UUID | None = None
    created_at: datetime
    updated_at: datetime


class PendingFileDeleteRow(BaseModel):
    """Pydantic row for PendingFileDelete."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    file_id: str
    delete_after: datetime
    created_at: datetime


RepoProofKind = Literal["public", "pat"]


class RepoAccessProof(BaseModel):
    """Bind-time evidence that the binder could read a specific repo.

    `at` is caller-supplied, not read from a clock inside this model or any
    store/pure function that constructs one — the shell that just performed
    the probe (a public-repo check or a PAT read) is the only place a
    timestamp should come from. `account_id` is nullable because a
    system-initiated proof (e.g. a one-shot operator backfill confirming a
    repo is public) has no acting person to attribute it to.
    """

    model_config = ConfigDict(frozen=True)

    kind: RepoProofKind
    at: datetime
    account_id: uuid.UUID | None


class AgentRepoBindingRow(BaseModel):
    """Pydantic row for AgentGitHubGrant."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    repo_url: str
    default_branch: str
    ma_secret_ref: str
    last_sync_at: datetime | None = None
    last_sync_error: str | None = None
    proof_kind: RepoProofKind | None = None
    proof_at: datetime | None = None
    proof_account_id: uuid.UUID | None = None
    created_at: datetime
    updated_at: datetime


class AgentMemoryStoreRow(BaseModel):
    """Pydantic row for AgentMemoryStore (agent memory feature)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    memory_store_id: str
    created_at: datetime


class GitHubAppInstallationRow(BaseModel):
    """Pydantic row for GitHubAppInstallation."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    installation_id: int
    account_login: str
    repo_full_names: tuple[str, ...]
    github_repo_full_names: tuple[str, ...] | None = None
    github_refreshed_at: datetime | None = None
    github_removed_at: datetime | None = None
    app: Literal["legacy", "github_app"] = "legacy"
    account_id: int | None = None
    account_type: str | None = None
    repository_selection: str | None = None
    permissions: dict[str, str] | None = None
    suspended_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class GitHubInstallationReconciliationRow(BaseModel):
    """A coalesced, leased refresh of one GitHub installation's repository set."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    installation_id: int
    generation: int
    claimed_generation: int | None
    state: str
    attempts: int
    available_at: datetime
    lease_owner: uuid.UUID | None
    lease_expires_at: datetime | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime


class GitHubPushResyncRow(BaseModel):
    """A coalesced, leased repository-ref resync job."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    repo_full_name: str
    ref: str
    delivery_id: str
    generation: int
    claimed_generation: int | None
    state: str
    attempts: int
    available_at: datetime
    lease_owner: uuid.UUID | None
    lease_expires_at: datetime | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime


class CredentialRequestRow(BaseModel):
    """Pydantic row for CredentialRequest — the credential-button handshake."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    token: str = Field(repr=False)
    kind: str
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    account_id: uuid.UUID
    target: str
    mcp_server_url: str | None
    connection_id: uuid.UUID | None = None
    shown: dict[str, Any] | None = None
    own_turn: bool = False
    requester_platform_user_id: str
    channel_id: str
    platform: str | None = None
    parent_channel_id: str | None = None
    origin_thread_id: str | None = None
    posted_message_id: str | None = None
    idempotency_key: uuid.UUID
    requested_work: str | None = None
    target_ma_agent_id: str | None = None
    target_name: str | None = None
    responder_name: str | None = None
    replaces_updated_at: datetime | None = None
    outcome: str | None = None
    created_at: datetime
    expires_at: datetime
    used_at: datetime | None


class McpOAuthFlowRow(BaseModel):
    """Pydantic row for McpOAuthFlow — one in-flight MCP OAuth authorization."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    state: str = Field(repr=False)
    request_token: str = Field(repr=False)
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    server_name: str
    mcp_server_url: str
    redirect_uri: str
    code_verifier: str = Field(repr=False)
    client_id: str | None
    client_secret_encrypted: str | None
    token_endpoint_auth_method: str | None
    token_endpoint: str | None
    authorization_endpoint: str | None
    resource: str | None
    scope: str | None
    created_at: datetime
    expires_at: datetime
    used_at: datetime | None
    completed_at: datetime | None


class McpSignInRow(BaseModel):
    """One of a person's finished MCP sign-ins: the agent, the server and where it lives."""

    model_config = ConfigDict(frozen=True)

    agent_id: uuid.UUID
    server_name: str
    mcp_server_url: str


class McpOAuthGrantRow(BaseModel):
    """One person's finished OAuth sign-in to an MCP server URL on one agent.

    The completed-flow projection: a `mcp_oauth_flows` row whose
    `completed_at` is set is the durable record that this account's grant was
    stored in its (account, agent) vault — not merely that it opened the
    link, which `used_at` records for anyone who reached the callback. Keyed
    by URL, which is what MA authenticates against; the server's name is
    per agent and not part of it. Erasing the platform user deletes the flow
    row, and with it the grant this row reports.
    """

    model_config = ConfigDict(from_attributes=True, frozen=True)

    agent_id: uuid.UUID
    account_id: uuid.UUID
    mcp_server_url: str


class MessageFeedbackRow(BaseModel):
    """Pydantic row for MessageFeedback — one thumbs-up/down reaction vote.

    `vote` is a bare `str` at the store boundary, the same narrowing
    precedent `CredentialRequestRow.kind` already sets — the `Vote` literal
    lives in `daimon.core.message_feedback`, not here.
    """

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    platform: str
    message_id: str
    channel_id: str
    platform_user_id: str
    ma_session_id: str | None
    vote: str
    feedback_text: str | None
    feedback_reasons: list[str] | None
    created_at: datetime
    updated_at: datetime


class RecordVoteResult(BaseModel):
    """Return of `record_vote`: the upserted row plus the voter's prior vote.

    `previous_vote` is the value the voter had recorded for this message
    before this call, and is `None` when this is their first vote on it.
    """

    model_config = ConfigDict(frozen=True)

    row: MessageFeedbackRow
    previous_vote: str | None


class WizardSessionRow(BaseModel):
    """Pydantic row for WizardSession — one multi-step wizard form's durable state."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: str
    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    requester_platform_user_id: str
    channel_id: str
    message_id: str
    spec: dict[str, Any]
    answers: dict[str, list[str]]
    current_step: int
    status: str
    created_at: datetime
    updated_at: datetime
    expires_at: datetime


McpTokenKind = Literal["agent", "operator", "cli"]
#: What a registered credential runs on, when not an ordinary chat/CLI/operator token.
McpTokenSurface = Literal["provider_turn"]
#: Distinguishes coding and report keys, internal agent credentials, and personal CLI keys.
McpTokenPurpose = Literal["coding", "report", "internal"]
"""An agent-scoped key, a scoped operator token, or a CLI token."""


class McpTokenRow(BaseModel):
    """Pydantic row for McpToken.

    Represents a minted MCP JWT registered in the `mcp_tokens` table. The
    verifier reads `revoked_at` (and, for operator tokens, `scopes`) on every
    request, so revoking or narrowing a token needs no secret rotation.
    """

    model_config = ConfigDict(from_attributes=True, frozen=True)

    jti: uuid.UUID
    account_id: uuid.UUID
    tenant_id: uuid.UUID
    kind: McpTokenKind
    agent_id: str | None
    scopes: tuple[str, ...]
    label: str | None
    created_at: datetime
    expires_at: datetime | None
    revoked_at: datetime | None
    max_issued_usd: Decimal | None
    issued_usd: Decimal
    renewed_until: datetime | None = None
    # The channel the token was minted in (`mcp_auth.coding_token_channel`).
    platform: str | None = None
    channel_id: str | None = None
    # `provider_turn`: minted for an OpenAI/Gemini turn, which has no confirmation card.
    surface: McpTokenSurface | None = None
    # Personal CLI keys use "internal". Ordinary CLI and operator credentials have no purpose.
    purpose: McpTokenPurpose | None = None
    # The coding tool a coding key was made for, when it was made for one.
    client: str | None = None
    # The jti of the first token of this operator token's renewal family, when it was renewed.
    renewal_root: uuid.UUID | None = None
    # The eval item the credential answers for; None outside evals.
    eval_item_id: uuid.UUID | None = None


def is_personal_read_row(row: McpTokenRow) -> bool:
    return row.kind == "cli" and row.purpose == "internal"


PersonalKeyOwnerFailure = Literal["link", "membership", "suspended", "missing_tenant"]


class CodingKeyClaimRow(BaseModel):
    """Pydantic row for CodingKeyClaim: one single-use code, never the code itself."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    ma_agent_id: str
    agent_name: str
    client: str
    batch: uuid.UUID
    created_at: datetime
    expires_at: datetime
    used_at: datetime | None
    jti: uuid.UUID | None


class FileUploadRow(BaseModel):
    """Pydantic row for FileUpload — a staged chat attachment.

    `content` is None between the mint and the sandbox's PUT; a consumer that
    reads a row with no content is looking at an upload that never landed, not
    at an empty file.
    """

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: str
    tenant_id: uuid.UUID
    person_id: uuid.UUID | None = None
    title: str
    display_filename: str
    content_type: str
    content: bytes | None
    created_at: datetime


FeatureTier = Literal["workspace", "agent", "channel", "thread", "routine"]
"""The tiers `feature_values` stores; the deployment tier is the `features` setting."""
FeatureSurface = Literal["web", "chat", "panel", "cli", "system", "spec", "migration"]
"""Where a feature was set: a `ChangeSurface`, an agent spec, or the 0187 migration."""


@dataclass(frozen=True)
class FeatureTarget:
    """One tier of one place; the ids a tier does not use are None."""

    tier: FeatureTier
    agent_id: str | None = None
    channel_id: str | None = None
    thread_key: str | None = None
    routine_id: uuid.UUID | None = None


class FeatureValueRow(BaseModel):
    """A feature set at one tier of one place."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    tier: FeatureTier
    agent_id: str
    channel_id: str
    thread_key: str
    routine_id: uuid.UUID | None = None
    key: str
    value: str
    locked: bool
    #: What a pinned feature's On covers (`pin_json`); None for every other value.
    pin: dict[str, JsonValue] | None = None
    set_by: uuid.UUID | None
    surface: FeatureSurface
    set_at: datetime
    revision: int


class ThreadAutoResponseRow(BaseModel):
    """One reply the agent posted in a thread unprompted (the rate-limit ledger)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: str
    thread_id: str
    message_id: str
    created_at: datetime


class ThreadAgentBindingRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: str
    parent_channel_id: str
    thread_id: str
    kind: Literal["setup", "handoff", "owner", "web"] = "setup"
    responder_ma_agent_id: str
    responder_name: str
    configuration_target_ma_agent_id: str | None
    configuration_target_name: str | None
    creator_account_id: uuid.UUID | None
    archived: bool
    locked: bool
    deleted: bool
    created_at: datetime
    updated_at: datetime


def helper_thread_key(thread_id: str, conversation: str, *, turn: uuid.UUID | None = None) -> str:
    """The key of a helper's own conversation in a thread: its session and provider slot.

    One per helper (`HelperAskRow.conversation`) and thread (and, as for any thread, per
    person), so asking a saved agent again in the same thread continues where it left off.
    A copy or a temporary helper lives for one asking `turn` (its origin's id), so its key
    names that too: every provider carries a slot's old conversation into its next. Pure.
    """
    key = f"{thread_id}~helper~{conversation}"
    return key if turn is None else f"{key}~{turn.hex}"


@dataclass(frozen=True)
class ReadStamp:
    origin_id: uuid.UUID
    message_id: str
    author_id: str
    principal_id: uuid.UUID
    grant: str
    holder: str
    fence: int


class TurnOriginRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    chat_session_id: str | None = None
    lease_holder: str | None = None
    lease_fence: int | None = None
    door_release_revision: int | None = None
    human_invocation: bool | None = None
    memory_read_only: bool | None = None
    attended: bool = False
    platform: str
    parent_channel_id: str
    thread_id: str
    responder_ma_agent_id: str
    responder_name: str
    configuration_target_ma_agent_id: str | None
    configuration_target_name: str | None
    is_setup: bool = False
    role: Role
    created_at: datetime
    expires_at: datetime
    sender_foreign: bool = False
    shared_channel: bool = False
    platform_channel_id: str | None = None
    platform_message_id: str | None = None
    direct_mention_message_id: str | None = None
    helper_of: uuid.UUID | None = None
    serves_helpers: bool = False
    self_helpers: bool = False
    helper_key: str | None = None
    helper_folder_token: str | None = Field(default=None, repr=False)
    helper_folder_blocked: bool = False
    own_dm_reach: bool = False
    reach_read: bool = False
    public_thread: bool = False

    @property
    def session_thread_id(self) -> str:
        """The thread key of this turn's session: a helper's own (`helper_thread_key`)."""
        if self.helper_of is None:
            return self.thread_id
        return self.helper_key or helper_thread_key(self.thread_id, self.responder_ma_agent_id)


class HostedReceiverOriginRow(TurnOriginRow):
    """Origin with the receiver names needed when a hosted route is undeclared."""

    hosted_receivers: tuple[str, ...] | None


HelperAskStatus = Literal["queued", "running", "done", "failed", "stopped"]


class UploadedFile(BaseModel):
    """A landed `file_uploads` row's facts, without its bytes."""

    model_config = ConfigDict(frozen=True)

    id: str
    name: str
    size: int


class HelperSetup(BaseModel):
    """How the asking agent set up a temporary helper (`ask_helper(helper="new")`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    model: str | None = None
    """The model asked for, as a thread's model pick names it; None for the asking agent's own."""
    tools: tuple[str, ...] = ()
    """What it gets of the asking agent's tools: `web_search`, `web_fetch` or the names of its
    connected servers. None by default: a sandbox and the shared folder only."""


class HelperAskRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    origin_id: uuid.UUID
    helper_agent_id: str
    helper_name: str
    lane: str | None = None
    title: str | None = None
    setup: HelperSetup | None = None
    message: str
    status: HelperAskStatus
    stop_requested: bool = False
    reply: str | None
    created_at: datetime
    finished_at: datetime | None
    files: list[UploadedFile] = []
    reply_files: list[UploadedFile] = []
    files_token: str | None = None

    @property
    def conversation(self) -> str:
        """Whose conversation this ask belongs to: a helper runs one of its asks at a time."""
        return self.lane or self.helper_agent_id


class HelperAskState(BaseModel):
    """An ask as the progress card and the desk's poll see it: no message, reply or files."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    helper_agent_id: str
    helper_name: str
    lane: str | None = None
    title: str | None = None
    status: HelperAskStatus
    stop_requested: bool = False
    created_at: datetime

    @property
    def conversation(self) -> str:
        return self.lane or self.helper_agent_id


class HelperFolderFileRow(BaseModel):
    """A file in the folder a turn shares with its helpers, without its bytes."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    path: str
    size: int
    sha256: str
    ask_id: uuid.UUID | None
    updated_at: datetime


class _Facts(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", from_attributes=True)


class CompatibilityItem(_Facts):
    name: str = Field(min_length=1)
    requires: tuple[Capability, ...]
    providers: tuple[Provider, ...] = PROVIDERS


class SourceRepresentation(_Facts):
    """Owner-verified translation of immutable source capabilities, never request intent."""

    source_pin: str = Field(pattern=r"^[0-9a-f]{64}$")
    target: AgentSpec
    credential_refs: tuple[str, ...] = ()
    unavailable_mcp_tools: tuple[str, ...] = ()
    # Captured for this turn's provider and deployment; never stored as consent.
    carded_publish_tools: bool = False
    unavailable_builtin_tools: tuple[str, ...] = ()
    environment: EnvironmentSpec | None = None
    # Whole capabilities a partial representation (an agent template) leaves out;
    # consent must declare each one.
    unavailable_capabilities: tuple[str, ...] = ()
    # Source skills, at concrete versions, the target installs per session (not on
    # its agent): every custom and channel skill within the profile's size limit.
    session_skills: tuple[SkillRef, ...] = ()
    # A measured skill's own name by id: a `skill:` drop keys it by id, people see this.
    skill_names: dict[str, str] = Field(default_factory=dict)
    # The target runs the source's execution tools in the provider's own sandbox
    # (an agent template: OpenAI's hosted bash, Gemini's code_execution), set up as
    # `environment` (None: the provider's default). `finer_drops.sandbox_losses`
    # names what the source's environment had beyond it.
    provider_execution: bool = False
    # Connections left out because the provider holds only so many connection names.
    over_limit_connectors: tuple[str, ...] = ()


class BackendAgent(_Facts):
    """Host-resolved scoped agent; never populate this from request ownership claims."""

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    name: str = Field(min_length=1)
    configuration_digest: str = Field(min_length=1)
    model: str | None = None
    skills: tuple[CompatibilityItem, ...] = ()
    mcps: tuple[CompatibilityItem, ...] = ()
    required_capabilities: tuple[Capability, ...] = ()
    shared_threads: bool = False
    # A member's copy whose inherited setup its owner may not read, so may not loosen.
    setup_hidden: bool = Field(default=False, exclude=True)
    # Owner-loaded preparation inputs are kept in memory, never in settings or logs.
    source: Agent | None = Field(default=None, exclude=True, repr=False)
    effective_spec: AgentSpec | None = Field(default=None, exclude=True, repr=False)
    # `effective_spec` before Daimon's own gating: what earlier consent pins hashed.
    ungated_spec: AgentSpec | None = Field(default=None, exclude=True, repr=False)
    # The owner's setup alone, before any place (a channel's skills, a person's
    # hidden servers) or Daimon's gating: what the consent pin hashes.
    owner_spec: AgentSpec | None = Field(default=None, exclude=True, repr=False)
    environment: Environment | None = Field(default=None, exclude=True, repr=False)
    resource_scope: Scope | None = Field(default=None, exclude=True, repr=False)
    resource_requirements: tuple[ResourceBinding, ...] = Field(default=(), exclude=True, repr=False)
    repository_sources: tuple[WorkspaceSource, ...] = Field(default=(), exclude=True, repr=False)
    resource_generations: tuple[tuple[str, datetime], ...] = Field(
        default=(), exclude=True, repr=False
    )
    asks_before_publishing: bool | None = Field(default=None, strict=True, exclude=True, repr=False)
    memory_required: bool | None = Field(default=None, strict=True, exclude=True, repr=False)
    memory_store_id: str | None = Field(default=None, exclude=True, repr=False)
    memory_read_only: bool | None = Field(default=None, strict=True, exclude=True, repr=False)
    memory_instructions: str | None = Field(default=None, exclude=True, repr=False)
    representations: tuple[SourceRepresentation, ...] = Field(default=(), exclude=True, repr=False)


class TenantBackendPolicy(_Facts):
    tenant_id: uuid.UUID
    revision: str
    # What this deployment has configured for the tenant (`provider_keys.team_providers`).
    providers: tuple[Provider, ...] = ("anthropic",)
    # The self-hosted model globs an admin allows, in order; None allows every offered model.
    selfhosted_models: tuple[str, ...] | None = None


PriceSource = Literal["reported", "table", "free"]


class SelfHostedSetupRow(_Facts):
    """A tenant's harness (`selfhosted_setups`)."""

    tenant_id: uuid.UUID
    environment_id: str
    agent_id: str
    harness_origin: str
    auth_ref: str
    default_model: str
    side_call_model: str | None = None
    infrastructure_usd: Decimal = Decimal(0)
    reply_limit_cents: int = 50
    max_tool_calls: int = 100


class ModelHost(_Facts):
    """One company a gateway may pass a model's requests to, by its own word."""

    slug: str
    name: str
    no_retention: bool = False
    # At most this many times the model's listed rates.
    input_multiplier: Decimal = Decimal(1)
    output_multiplier: Decimal = Decimal(1)
    context_window: int | None = None
    max_output_tokens: int | None = None


class HostRule(_Facts):
    """Who may run an agent's model: only the hosts in `only` (empty: any), and with
    `no_retention` only those that keep no data. Neither: any host."""

    no_retention: bool = False
    only: tuple[Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9-]{0,79}$")], ...] = Field(
        default=(), max_length=100
    )

    @field_validator("only")
    @classmethod
    def _in_order(cls, only: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(sorted(set(only)))

    @property
    def any_host(self) -> bool:
        return not self.no_retention and not self.only


class SelfHostedModelRow(_Facts):
    """One model a tenant's harness offers (`selfhosted_models`); rates as stored there."""

    tenant_id: uuid.UUID
    environment_id: str
    model_id: str
    name: str
    provider: str
    context_window: int | None
    max_output_tokens: int | None
    input: tuple[str, ...]
    supports: tuple[str, ...]
    price_input: Decimal
    price_output: Decimal
    price_cache_read: Decimal
    price_cache_write: Decimal | None
    price_web_search: Decimal | None
    price_request: Decimal
    long_context_above_tokens: int | None
    long_context_input_multiplier: Decimal | None
    long_context_output_multiplier: Decimal | None
    price_source: PriceSource
    price_as_of: date
    fetched_at: datetime
    # Who runs it; None when the harness can't say or can't hold a request to them.
    hosts: tuple[ModelHost, ...] | None = None


class AgentBackendRevision(_Facts):
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    local: int = Field(ge=1)
    backend: Provider | None
    model: str | None = None
    # The agent's own settings; None is the backend's default.
    profile: str | None = None
    requires: dict[Capability, CapabilityRequirement] | None = None
    thread_mode: ThreadMode | None = None
    effort: Effort | None = None
    environment: str | None = Field(default=None, pattern=r"^sh_env_")
    # Who may run its model; None is any host.
    hosts: HostRule | None = None
    agent_name: str
    preview_digest: str
    digest: str
    previous_local: int | None
    created_at: datetime
    # Read and ignored: the losses a switch was confirmed with, before switches applied at once.
    drop_consent: dict[str, JsonValue] | None = Field(default=None, exclude=True)

    @property
    def born(self) -> bool:
        """`record_born_backend`'s row: where a record created there runs, not a switch."""
        return self.preview_digest == self.digest


class CompatibilityPreview(_Facts):
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    target_backend: Provider
    setting_revision: int = Field(ge=0)
    policy_revision: str
    unsupported_skills: tuple[str, ...]
    unsupported_mcps: tuple[str, ...]
    unsupported_capabilities: tuple[str, ...]
    shared_thread_limits: tuple[str, ...]
    cost_line: str
    allowed: bool
    digest: str
    # What the target can't carry, from a captured source (`AgentSpec.declared_drops`).
    declared_drops: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)
    # Run by the host in place of the native feature, never lost (`source_translations`).
    translated_capabilities: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)
    # The name each lost skill shows; its `skill:` drop keys it by id.
    skill_names: dict[str, str] = Field(default_factory=dict, exclude_if=lambda value: not value)
    # Set only when an admin picked a model other than the provider default.
    target_model: str | None = Field(default=None, exclude_if=lambda value: value is None)
    # The agent's own profile, requirements and thread mode, only when any is set.
    target_settings: dict[str, JsonValue] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class WatchRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)
    id: uuid.UUID
    tenant_id: uuid.UUID
    owner_account_id: uuid.UUID
    owner_external_id: str
    platform: str
    # None: the principal is on `platform`.
    principal_platform: str | None = None
    parent_channel_id: str
    thread_id: str
    agent_id: str
    agent_name: str
    session_id: str | None
    delivery: WatchDelivery = "thread"
    instructions: str
    producer: str
    page_id: uuid.UUID
    revision: int
    source: str
    status: str
    # None is a permanent watch.
    expires_at: datetime | None
    permanent_approved_by: uuid.UUID | None = None
    paused_at: datetime | None = None
    max_turns_per_day: int
    max_fires: int | None
    fire_count: int
    baseline: dict[str, object]
    rule: dict[str, object]
    source_state: dict[str, object]
    lease_owner: str | None
    lease_expires_at: datetime | None
    next_check_at: datetime | None
    backoff_until: datetime | None
    consecutive_errors: int


class WatchEvidenceRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)
    id: uuid.UUID
    watch_id: uuid.UUID
    producer: str
    event_id: str
    payload: str
    wake_key: uuid.UUID
    accepted_at: datetime


class WatchFiringRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)
    wake_key: uuid.UUID
    watch_id: uuid.UUID
    revision: int
    generation: int
    events: list[dict[str, str]]
    omitted: int
    created_at: datetime
    delivery_thread_id: str | None = None
    delivery_session_id: str | None = None


WebPersonKind = Literal["member", "visitor"]
WebPersonStatus = Literal["active", "suspended"]
WebRoleGrant = Literal["owner", "admin"]


class WebPersonRow(BaseModel):
    """One person in one workspace, as the web app knows them."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    kind: WebPersonKind
    display_name: str
    workspace_name: str
    email: str | None
    status: WebPersonStatus
    invite_id: uuid.UUID | None
    invited_by_account_id: uuid.UUID | None
    last_seen_at: datetime
    created_at: datetime


class WebIdentityRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    person_id: uuid.UUID
    provider: str
    issuer: str
    subject: str
    label: str
    groups: tuple[str, ...]
    linked_at: datetime

    @field_validator("groups", mode="before")
    @classmethod
    def _groups_tuple(cls, value: object) -> object:
        return tuple(cast("list[str]", value)) if isinstance(value, list) else value


class WebSessionRow(BaseModel):
    """A live browser sign-in. The cookie token itself is never stored."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    provider: str
    issuer: str
    subject: str
    current_person_id: uuid.UUID
    tenant_id: uuid.UUID
    created_at: datetime
    last_seen_at: datetime
    expires_at: datetime
    roles_checked_at: datetime
    login_id: uuid.UUID | None = None


class WebLoginSessionPersonRow(BaseModel):
    """A person one session of a login reaches, and the person that session is working as."""

    model_config = ConfigDict(frozen=True)

    session_id: uuid.UUID
    current_person_id: uuid.UUID
    person_id: uuid.UUID


class WebLoginAccountRow(BaseModel):
    """A sign-in account in a login, and when its provider last vouched for it."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    login_id: uuid.UUID
    provider: str
    subject: str
    display_name: str
    last_proven_at: datetime


class ChatStandingRow(BaseModel):
    """The chat account a person's account has in one workspace, against its member list."""

    model_config = ConfigDict(frozen=True)

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform: str
    platform_user_id: str
    # The workspace's member list was loaded in full at least once.
    synced: bool
    member: bool
    is_admin: bool
    foreign_home_id: str | None = None

    @property
    def admitted(self) -> bool:
        """Still in the workspace. An unsynced list knows nothing, so the sign-in's proof stands."""
        return self.member or not self.synced


class WebNodeTokenRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    person_id: uuid.UUID
    token_key: str
    tenant_id: uuid.UUID
    access_token_enc: bytes
    expires_at: datetime


ServerSkillStatus = Literal["current", "pending", "unavailable"]


class ServerSkillRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    server: str
    uri: str
    name: str
    skill_id: str
    version_label: str | None
    digest: str
    manifest: dict[str, str]
    """Each file's sha256 hex digest by path."""
    allowed_tools: JsonValue
    status: ServerSkillStatus
    pending_digest: str | None
    pending_label: str | None
    pending_changes: dict[str, list[str]] | None
    """`added`, `removed` and `changed` paths of the update awaiting approval."""
    added_by_account_id: uuid.UUID | None
    last_checked_at: datetime | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime


class ServerSkillDeploymentRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    mirror_id: uuid.UUID
    provider: str
    tenant_id: uuid.UUID
    digest: str
    version: str


WebInviteKind = Literal["invite", "sign_in", "owner"]
WebInviteRole = Literal["visitor", "member"]
WebAgentWho = Literal["everyone", "groups", "invites"]


class WebInviteRow(BaseModel):
    """A link into a workspace (see `WebInvite`), with the agents it opens."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    kind: WebInviteKind
    email: str
    role: WebInviteRole
    credit_usd: Decimal
    allow_files: bool
    person_id: uuid.UUID | None
    created_by_account_id: uuid.UUID | None
    created_at: datetime
    expires_at: datetime
    accepted_at: datetime | None
    accepted_by_person_id: uuid.UUID | None
    revoked_at: datetime | None
    agent_ids: tuple[str, ...] = ()


class WebAgentGrantRow(BaseModel):
    """Whether an agent chats on the web and with whom (see `WebAgentGrant`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    agent_id: str
    web: bool = True
    who: WebAgentWho = "everyone"
    groups: tuple[str, ...] = ()


DmGrantMode = Literal["members", "listed", "excluded"]
DmRuleSubject = Literal["user", "group", "everyone"]


class DmAgentGrantRow(BaseModel):
    """Who may DM one agent (see `DmAgentGrant`); `members` when unset."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    agent_name: str
    who: DmGrantMode = "members"
    user_ids: tuple[str, ...] = ()
    group_ids: tuple[str, ...] = ()
    set_by: str | None = None


class DmRuleRow(BaseModel):
    """One ordered routing rule (see `DmRule`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    position: int
    subject: DmRuleSubject
    subject_id: str | None = None
    agent_name: str | None = None
    locked: bool = False
    set_by: str | None = None


class DmAgentPickRow(BaseModel):
    """A person's chosen DM agent in a workspace (see `DmAgentPick`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_name: str


class WebWorkspaceSettingsRow(BaseModel):
    """A workspace's web app choices (see `WebWorkspaceSettings`); defaults when unset."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    modules_off: tuple[str, ...] = ()
    default_agent: str | None = None


class WebAuditRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    at: datetime
    actor_account_id: uuid.UUID | None
    action: str
    target: str
    target_person_id: uuid.UUID | None
    target_invite_id: uuid.UUID | None
    detail: str | None


class WebStep(BaseModel):
    """One tool call of a reply, as the web chat lists it."""

    model_config = ConfigDict(frozen=True)

    id: str
    label: str
    detail: str | None = None
    status: Literal["running", "done", "error"]
    ms: int | None = None
    #: The tool the call named, so the page can tell which edits it made.
    tool: str | None = None


class WebAttachment(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: str
    name: str
    size: int


class WebOutputFile(BaseModel):
    """A file a turn made, kept as a `file_uploads` row; `kind` picks its icon."""

    model_config = ConfigDict(frozen=True)

    id: str
    name: str
    size: int
    kind: Literal["csv", "xlsx", "pdf", "png"]


ArtifactAccess = Literal["workspace", "people", "public"]
"""Who may open a page: every member plus `people`, only `people`, or anyone with its link."""
DataAccess = Literal["off", "read", "write"]
"""What a page's own code may do with its shared data; tools may always read and write."""


class CollectionRule(BaseModel):
    """What a page's viewers may do in one collection: `own` is the documents they created.
    Managers are not bound by it, nor are tools acting for one."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    read: Literal["all", "own"] = "all"
    write: Literal["all", "own", "none"] = "all"


class LockReader(BaseModel):
    """A locked page's reader: their Google sign-in opens it, their Discord id names them in
    chat, and `account_id` is that Discord id's account here."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    email: Annotated[str, Field(min_length=3)]
    google_sub: Annotated[str, Field(min_length=1)]
    discord_id: Annotated[str, Field(min_length=1)]
    account_id: uuid.UUID


class LockWriter(BaseModel):
    """The one published workflow version whose live runs may query and write the page."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    workflow_id: uuid.UUID
    version: int


class PageLock(BaseModel):
    """An operator's lock (`access.check_lock`): `version` is the HTML it
    freezes, `until` when its writer stops."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    readers: tuple[LockReader, ...]
    until: datetime
    version: int
    writer: LockWriter | None = None


class ArtifactRow(BaseModel):
    """An artifact page. `link_secret` is the decrypted secret of a public page's link."""

    model_config = ConfigDict(frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    public_id: str
    slug: str
    title: str
    agent_id: str
    owner_account_id: uuid.UUID
    access: ArtifactAccess
    people: tuple[uuid.UUID, ...]
    editors: tuple[uuid.UUID, ...]
    editors_can_share: bool
    data: DataAccess
    events: bool
    ask: bool
    data_scale: int
    link_secret: str | None = Field(default=None, repr=False)
    imported_from: str | None = None
    expires_at: datetime | None
    current_version: int
    size_bytes: int
    data_revision: int
    collection_rules: dict[str, CollectionRule] = Field(default_factory=dict[str, CollectionRule])
    lock: PageLock | None = None
    created_at: datetime
    updated_at: datetime


class ArtifactVersionRow(BaseModel):
    """One published version; `html` is left empty by listings."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    artifact_id: uuid.UUID
    version: int
    html: str
    size_bytes: int
    published_by_account_id: uuid.UUID | None
    agent_id: str
    origin_platform: str | None
    origin_thread_id: str | None
    origin_message_id: str | None
    created_at: datetime


class ArtifactDocumentRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    artifact_id: uuid.UUID
    collection: str
    doc_id: str
    data: dict[str, JsonValue]
    size_bytes: int
    updated_by: str | None
    updated_by_account_id: uuid.UUID | None
    created_by_account_id: uuid.UUID | None
    revision: int
    created_at: datetime
    updated_at: datetime


class ArtifactUsage(BaseModel):
    """A page's own data (Daimon's `_` collections excluded), in documents and bytes."""

    model_config = ConfigDict(frozen=True)

    documents: int
    bytes: int


class ArtifactCollectionRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    documents: int
    bytes: int


class WebArtifactRef(BaseModel):
    """An artifact a web reply published, for its chat card."""

    model_config = ConfigDict(frozen=True)

    id: uuid.UUID
    title: str
    url: str
    version: int
    access: ArtifactAccess


class WebApprovalCard(BaseModel):
    """A write waiting on its requester's approval."""

    model_config = ConfigDict(frozen=True)

    id: str
    kind: Literal["approval"] = "approval"
    # An expired or stopped card reads as denied; its footer says why.
    state: Literal["pending", "approved", "always", "denied"]
    title: str
    consequence: str | None = None
    details: tuple[str, ...] = ()
    fold_details: bool = False
    footer: str | None = None
    always_allowed: bool = False
    # What the two buttons say, yes first, where not the usual words.
    buttons: tuple[str, str] | None = None
    # Who asked, when a helper's tool call raised it.
    note: str | None = Field(default=None, exclude_if=lambda value: value is None)


class WebRefusalCard(BaseModel):
    """Why a turn did not run, and who can help."""

    model_config = ConfigDict(frozen=True)

    id: str
    kind: Literal["refusal"] = "refusal"
    title: str
    body: str
    help: str
    # The one button the card offers an admin; None for everyone else.
    action: Literal["switch_back_to_claude"] | None = None


class WebCredentialCard(BaseModel):
    """A key an agent asked its requester for; the value goes to the vault only."""

    model_config = ConfigDict(frozen=True)

    id: str  # the credential request's idempotency key, never its token
    kind: Literal["credential"] = "credential"
    state: Literal["pending", "saved", "skipped"]
    headline: str
    fact: str
    key: str


WebCard = Annotated[
    WebApprovalCard | WebCredentialCard | WebRefusalCard, Field(discriminator="kind")
]


class WebMessageBlocks(BaseModel):
    """What a web message carries beside its text (`web_messages.blocks`)."""

    model_config = ConfigDict(frozen=True)

    steps: tuple[WebStep, ...] = ()
    files: tuple[WebOutputFile, ...] = ()
    attachments: tuple[WebAttachment, ...] = ()
    card: WebCard | None = None
    # Artifacts this reply's turn published (`artifact_pages.published_in`).
    artifacts: tuple[WebArtifactRef, ...] = ()
    # What this reply could not send, in the core words (`render_skip_notice`).
    notices: tuple[str, ...] = ()
    # A page's code wrote this message (`daimon.ask`), not the person: untrusted text.
    from_page: bool = False
    # Part of the cost was not known when the reply ended (`web_chat.priced` prices it again).
    cost_estimated: bool = Field(default=False, exclude_if=lambda value: not value)


WebMessageStatus = Literal["running", "done", "stopped", "interrupted"]


class WebThreadRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    person_id: uuid.UUID
    agent_id: str
    agent_name: str
    title: str
    #: What the thread is about, such as `{"kind": "workflow", "id": ...}`; None for a chat.
    subject: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime
    deleted_at: datetime | None
    artifact_id: uuid.UUID | None = None


class WebMessageRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    thread_id: uuid.UUID
    role: Literal["user", "assistant"]
    content: str
    blocks: WebMessageBlocks
    turn_id: uuid.UUID | None
    status: WebMessageStatus
    cost_usd: Decimal | None
    duration_ms: int | None
    feedback: Literal["up", "down"] | None
    seq: int
    created_at: datetime
    usage_refs: list[dict[str, str]] = []
    #: Whether `cost_usd` holds a request billed at an estimate; set by `web_chat.priced`.
    cost_estimated: bool = False


MonitoredPlatform = Literal["discord", "slack", "teams", "web", "mcp"]
#: "notice" is only on rows written while Daimon still told people; nothing writes it now.
MonitoredKind = Literal["question", "answer", "tool", "notice"]


class MonitoredEventRow(BaseModel):
    """A kept question, answer or MCP tool call, or an older shown notice
    (`stores.monitoring`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    platform: MonitoredPlatform
    account_id: uuid.UUID
    conversation: str | None
    turn_ref: str | None
    kind: MonitoredKind
    content: str | None
    tool_name: str | None
    outcome: str | None
    created_at: datetime


class MonitoredConversationRow(BaseModel):
    """One person's kept conversation with an agent: its question and tool counts and
    span. MCP tool calls have no conversation, so a day of them is one (`conversation` is
    None and `day` the UTC date); `cursor_id` pages the list (`stores.monitoring`)."""

    model_config = ConfigDict(frozen=True)

    platform: MonitoredPlatform
    account_id: uuid.UUID
    conversation: str | None
    day: str
    questions: int
    tools: int
    first_at: datetime
    last_at: datetime
    cursor_id: uuid.UUID


class PendingCarryOverRow(BaseModel):
    """A replacement session's framing not yet sent (`stores.pending_carry_overs`)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    user_prefix: str
    system_blocks: tuple[BetaManagedAgentsSystemContentBlockParam, ...]


OpsIssueStateName = Literal["resolved", "muted"]


class OpsEventRow(BaseModel):
    """One stored ops event (`stores.ops_events`), coalesced: `count` occurrences."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    occurred_at: datetime
    count: int
    code: OpsCode
    area: OpsArea
    severity: OpsSeverity
    reason: str | None
    fingerprint: str
    agent_id: str | None
    routine_id: uuid.UUID | None
    watch_id: uuid.UUID | None
    account_id: uuid.UUID | None
    platform: str | None
    channel_id: str | None
    thread_id: str | None
    session_id: str | None
    subject_key: str | None
    release: str | None
    note: str | None
    workflow_run_id: uuid.UUID | None = None


class OpsIssueStateRow(BaseModel):
    """An admin's resolve or mute of one issue."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    fingerprint: str
    state: OpsIssueStateName
    by_account_id: uuid.UUID | None
    at: datetime


class OpsIssueGroupRow(BaseModel):
    """One fingerprint's events grouped: counted from `since`, seen over their whole life.

    `latest` is the newest event, for what varies within an issue (agent, platform, release).
    """

    model_config = ConfigDict(frozen=True)

    fingerprint: str
    events: int
    people: int
    first_seen: datetime
    last_seen: datetime
    latest: OpsEventRow
    state: OpsIssueStateRow | None


type WriteProofStatus = Literal[
    "pending",
    "approved",
    "denied",
    "expired",
    "retired",
    "claimed",
    "done",
    "failed",
    "unconfirmed",
]
type CanonicalUUID = Annotated[str, Field(pattern=r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")]
type ProofIdentifier = Annotated[str, Field(pattern=r"^[^\x00-\x20\x7f-\x9f]+$")]
# An unpadded SHA-256 base64url digest has two zero padding bits in its last character.
type ProofDigest = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]$")]

# Reserved in destination_key; a repeat check must use server and tool when this is stored.
INDISTINGUISHABLE_DESTINATION: Final = "indistinguishable"


class _ProofValue(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True, strict=True)


class ProofSource(_ProofValue):
    guild_id: ProofIdentifier
    parent_channel_id: ProofIdentifier
    thread_id: ProofIdentifier
    message_id: ProofIdentifier
    provider_session_id: ProofIdentifier
    principal_id: CanonicalUUID

    @property
    def private(self) -> bool:
        """A private chat's row keeps its `dm:` scope as its thread, which no room can have.

        `guild_id` is then the workspace the request was made for, not where the chat is.
        """
        return self.thread_id.startswith("dm:")


class ProofExecution(_ProofValue):
    origin_id: CanonicalUUID
    mapping_id: CanonicalUUID
    token_id: CanonicalUUID
    recovery_deadline: datetime
    attempt_digest: ProofDigest

    @field_validator("recovery_deadline", mode="before")
    @classmethod
    def _utc_deadline(cls, value: object) -> datetime:
        if isinstance(value, datetime) and value.utcoffset() == timedelta(0):
            return value
        if isinstance(value, str) and re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{6})?Z", value
        ):
            return datetime.fromisoformat(value)
        raise ValueError("proof deadline must be a UTC timestamp")


class ProofAttachment(_ProofValue):
    upstream_url: str
    relay_url: str
    registration_digest: ProofDigest

    @field_validator("upstream_url", "relay_url")
    @classmethod
    def _safe_url(cls, value: str) -> str:
        if not valid_door_url(value):
            raise ValueError("proof URL must be a secure endpoint without credentials")
        return value


class ProofAuthority(_ProofValue):
    destination_key: ProofIdentifier
    authority_digest: ProofDigest


class ProofDeclaration(_ProofValue):
    kind: Literal["write", "needs_a_person"]
    cannot_undo: bool


class ProofEvidence(_ProofValue):
    source: ProofSource
    execution: ProofExecution
    attachment: ProofAttachment
    authority: ProofAuthority
    declaration: ProofDeclaration


class ProofCard(_ProofValue):
    message_ids: tuple[ProofIdentifier, ...]
    posted: bool

    @field_validator("message_ids", mode="before")
    @classmethod
    def _ordered_ids(cls, value: object) -> object:
        return tuple(cast("list[object]", value)) if isinstance(value, list) else value

    @model_validator(mode="after")
    def _posted_locator(self) -> ProofCard:
        if self.posted and not self.message_ids:
            raise ValueError("a posted proof must have a confirmed message")
        return self


class ProofReceipt(_ProofValue):
    text: Annotated[str, Field(max_length=MAX_RESPONSE_BYTES)] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    reason: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @field_validator("text", "reason")
    @classmethod
    def _stored_string(cls, value: str | None) -> str:
        if value is None or "\0" in value:
            raise ValueError("invalid proof receipt field")
        return value

    @model_validator(mode="after")
    def _bounded(self) -> ProofReceipt:
        # Match the byte count of PostgreSQL's JSONB text, including keys and escapes.
        if len(json.dumps(self.model_dump(), ensure_ascii=False).encode()) > MAX_RESPONSE_BYTES:
            raise ValueError("proof receipt is too large")
        return self


class WriteProofRow(_ProofValue):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform_user_id: str
    agent_id: uuid.UUID
    run_id: uuid.UUID
    decision_id: str
    server: str
    tool: str
    arguments: str
    evidence: ProofEvidence
    card: ProofCard
    status: WriteProofStatus
    created_at: datetime
    expires_at: datetime
    answered_at: datetime | None
    claimed_at: datetime | None
    finished_at: datetime | None
    unconfirmed_at: datetime | None
    receipt: ProofReceipt | None
    allowed_by: Literal["rule"] | None = None
    """What allowed the write when no person pressed a card: "rule", an admin's full access."""
