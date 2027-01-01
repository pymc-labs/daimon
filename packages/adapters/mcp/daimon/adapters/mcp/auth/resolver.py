"""Role resolution — reads from DB-populated JWT claims.

Role is stashed in `claims["role"]` by `DaimonJWTVerifier.verify_token`
(which reads the DB `accounts.role` column). `resolve_role` is a pure sync
function that maps the claim string to the `Role` enum; unknown/missing defaults
to USER (safe default).

The `AuthIdentity` dataclass is what tool handlers read from
`await ctx.get_state("auth")` — it's the ONLY place role/account
information flows into tool code.

Two optional fields are populated from JWT claims by `IdentityMiddleware`:
  - `platform`: the caller's platform (e.g. "discord"), or None for v1.0-style tokens.
  - `external_id`: the caller's guild snowflake (from tenant.external_id), or None.
Existing tools (agents/sessions/time/environments/skills/vault) ignore these fields.
Routines tools require both to be non-None and raise `ToolError` otherwise.

One optional field is populated from the JWT `agent_id` claim:
  - `agent_id`: the MA agent UUID for the caller's agent-session token, or None.
The MCP `get_cli_token` tool reads this server-side instead of accepting it as a tool
parameter (confused-deputy mitigation). Path B (most-recent-active-session
walks) and Path C (re-call MA `sessions.retrieve`) are explicitly REJECTED.

The separate ``chat_agent_id`` claim populates ``chat_agent_id`` only. Ordinary
chat keeps ``agent_id=None``. Origin tools additionally require the signed
``chat_session_id`` grant to match the live origin's server-prepared session.

``hold`` comes from the signed hold claim of a held turn's chat credential, which the
verifier admitted only because it matched the token row's channel binding. A held
identity is never an administrator and sees only the tools on the held allowlist
(`daimon.adapters.mcp.middleware.held_tools`).

``token_kind``, ``token_jti`` and ``scopes`` come from the token's registry row
(the verifier writes them under verifier-only claim keys). An operator token
sees only the tools tagged with its scopes.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from daimon.core.admin_actions import DelegatedAction, admin_for_action, is_personal_user_credential
from daimon.core.admin_authority import Absence
from daimon.core.channel_audience import AudienceMode
from daimon.core.contained_run import ContainedClaim, ContainedGrant, parse_contained_claim
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import McpTokenKind, Role
from daimon.core.turn_hold import TurnHold

if TYPE_CHECKING:
    from daimon.adapters.mcp.contained_access import ContainedDecision


@dataclass(frozen=True, kw_only=True)
class AuthIdentity:
    account_id: uuid.UUID
    tenant_id: uuid.UUID
    role: Role
    platform: str | None = None
    external_id: str | None = None  # guild snowflake from tenant.external_id
    agent_id: uuid.UUID | None = None
    # Signed routine execution grant, never a tool argument.
    routine_id: uuid.UUID | None = None
    execution_id: uuid.UUID | None = None
    routine_started_private: bool | None = None
    # A workflow run's step grant names its run in place of `routine_id`.
    workflow_run_id: uuid.UUID | None = None
    # Ordinary chat execution identity (see the module docstring).
    chat_agent_id: uuid.UUID | None = None
    platform_user_id: str | None = None
    # A person signed in to the MCP hub with their platform login, set only by the hub's
    # own identity. Never a token kind: an agent, coding or CLI key's holder is not
    # established as one person (`daimon.core.agent_chat_requester`).
    signed_in_person: bool = False
    # Resolved from current platform authority and grants at the request boundary.
    # Platform callers never inherit a baked JWT admin claim.
    is_admin: bool = False
    # Separately attested; delegated admins never acquire this bit.
    is_platform_admin: bool = False
    # Live membership evidence, never copied from token claims or account role ids.
    verified_role_ids: tuple[str, ...] = ()
    # The platform says now that the person is no member, or can't say. Read only to make an agent.
    absence: Absence | None = None
    # An empty tuple is the verifier's default and does not prove a role check ran.
    # against the token row; None for every unheld credential.
    hold: TurnHold | None = None
    # The `audience_hold` mode when the caller already knows it; None means the write guard
    # reads it, once per call. `off` here skips the read (hand-built identities of tests).
    audience_mode: AudienceMode | None = None
    # The principal was verified to belong to another organisation (read live from
    # the principal by the verifier): a client on every call, held credential or not.
    foreign_home_id: str | None = None
    # Signed execution grant; never supplied as a tool parameter.
    slack_turn_context_id: uuid.UUID | None = None
    # Signed grant for one isolated provider session, never a tool argument.
    chat_session_id: str | None = None
    # A provider turn's signed seals (`SEAL_CLAIM`): sealed sessions it reads stay inside them.
    seal_ids: frozenset[str] = frozenset()
    # Set from the token's `mcp_tokens` row by the verifier; None for jti-less tokens.
    is_chat_execution: bool = False
    token_kind: McpTokenKind | None = None
    token_label: str | None = None
    token_jti: uuid.UUID | None = None
    # The eval item the token's row is bound to (`EVAL_ITEM_CLAIM`); None outside evals.
    eval_item_id: uuid.UUID | None = None
    # What an operator token may call, read from its row on every request.
    scopes: frozenset[str] = frozenset()
    # The channel the agent key was minted in, from its mcp_tokens row; read
    # through `token_channel_id`.
    bound_channel_id: str | None = None
    # Signed provider prohibition survives agent deletion until token expiry.
    anthropic_disabled: bool = False
    # A provider turn with no confirmation card: confirmation-gated tools refuse.
    no_confirmation_surface: bool = False
    # The one press-approved call this credential may run (`daimon.core.host_calls`).
    confirmed_call_id: uuid.UUID | None = None
    # Who asked in a shared thread; signed only on a shared thread's credential.
    requester_account_id: uuid.UUID | None = None
    # A provider turn's signed leave to run host built-ins when nobody attends.
    host_builtins: bool = False
    # The daimon tools a chat agent enables by name (`stores.agent_daimon_tools`);
    # None when its toolset enables every tool.
    daimon_tools: frozenset[str] | None = None
    # Whether the caller's agent has Daimon's reshaped own tools (`daimon.core.own_tools`):
    # the agent of a chat or agent credential, read from its toolset; no agent, the older set.
    new_own_tools: bool = False
    # An Action step's one call (`mcp_auth.ACTION_STEP_CLAIM`): the run-as person with
    # no admin standing, calling only that step's tool (`capability_gate.step_refusal`).
    action_step: bool = False
    # An isolated agent's: its claim (`mcp_auth.ISOLATED_CLAIM`), or the agent as it is now.
    isolated: bool = False
    # Verified against the credential's own row by the token verifier.
    contained_claim: ContainedClaim | None = None
    contained_grant: ContainedGrant | None = None
    # What the gate decided for this one call; everything the call runs reads it here.
    contained_decision: ContainedDecision | None = field(default=None, compare=False, repr=False)
    # A mail-deciding step's credential (`mcp_auth.CONTENT_FREE_CLAIM`): it is listed what its
    # step's terms name and calls only the two mail tools (`capability_gate.step_refusal`).
    content_free: bool = False

    @property
    def answer_role_ids(self) -> tuple[str, ...] | None:
        """Live roles for an answer read, excluding Discord's everyone pseudo-role."""
        if not self.verified_role_ids:
            return None
        return tuple(role for role in self.verified_role_ids if role != self.external_id)

    def admin_for(self, action: DelegatedAction | None = None) -> bool:
        return (
            admin_for_action(
                platform_admin=self.is_platform_admin,
                daimon_admin=self.is_admin,
                action=action,
            )
            and self.holds_own_authority
        )

    @property
    def holds_own_authority(self) -> bool:
        """Not an external agent key, a held credential or another organisation's client: the
        caller acts as themselves, so their own configuration authority applies."""
        return (
            not self.is_external_agent
            and self.hold is None
            and not self.client
            and not self.action_step
        )

    @property
    def is_personal_user(self) -> bool:
        """Human-held user credentials only; execution shape never confers human intent."""
        return (
            self.hold is None
            and not self.client
            and is_personal_user_credential(
                token_kind=self.token_kind,
                token_label=self.token_label,
                is_chat_execution=self.is_chat_execution,
                execution_bindings=(
                    self.agent_id,
                    self.chat_agent_id,
                    self.routine_id,
                    self.workflow_run_id,
                    self.execution_id,
                    self.chat_session_id,
                    self.slack_turn_context_id,
                ),
            )
        )

    @property
    def fire_bound(self) -> bool:
        """A routine's fire or a workflow run's step signed this credential."""
        return self.routine_id is not None or self.workflow_run_id is not None

    @property
    def server_decides_step(self) -> bool:
        """A provider turn's or a self-hosted harness's credential: no Managed Agents session
        decides its workflow step's calls, so Daimon's server does
        (`capability_gate.step_refusal`)."""
        return self.daimon_builtins

    @property
    def daimon_builtins(self) -> bool:
        """A provider turn's or a self-hosted harness's credential, both signed by the server:
        no Managed Agents session holds its memory or page fetch, so Daimon's tools do."""
        return self.no_confirmation_surface or self.anthropic_disabled

    @property
    def is_external_agent(self) -> bool:
        """External keys cannot inherit their owner's configuration authority."""
        return self.agent_id is not None or (
            self.token_kind == "agent" and not self.is_chat_execution
        )

    @property
    def is_operator(self) -> bool:
        return self.token_kind == "operator"

    @property
    def client(self) -> bool:
        """The caller is from another organisation (or unknown for this turn): its held
        credential says so, or its principal is marked foreign."""
        return (self.hold is not None and self.hold.client) or self.foreign_home_id is not None


def contained_identity_from_claims(
    claims: Mapping[str, object], grant: ContainedGrant
) -> AuthIdentity | None:
    """One verified row binding, with the turn claims needed by the live asker."""
    from daimon.adapters.mcp.auth.verifier import FOREIGN_HOME_CLAIM
    from daimon.adapters.mcp.middleware.mcp_identity import hold_from_claims, token_fields
    from daimon.core.mcp_auth import (
        ACTION_STEP_CLAIM,
        CONTAINED_CLAIM,
        ROUTINE_STARTED_PRIVATE_CLAIM,
    )

    run = grant.binding
    claim = parse_contained_claim(claims.get(CONTAINED_CLAIM))
    if run is None or claim is None or claim != ContainedClaim.of(grant, run):
        return None

    def named_uuid(name: str) -> uuid.UUID | None:
        raw = claims.get(name)
        try:
            return uuid.UUID(raw) if isinstance(raw, str) else None
        except ValueError:
            return None

    if run.kind == "private_job" and named_uuid("execution_id") != run.id:
        return None

    chat_id = claims.get("chat_session_id")
    asker = claims.get("platform_user_id")
    external = claims.get("external_id")
    private = claims.get(ROUTINE_STARTED_PRIVATE_CLAIM)
    home = claims.get(FOREIGN_HOME_CLAIM)
    return AuthIdentity(
        tenant_id=run.tenant_id,
        account_id=run.account_id,
        role=Role.USER,
        platform=run.platform,
        external_id=external if isinstance(external, str) else None,
        platform_user_id=asker if isinstance(asker, str) else None,
        chat_agent_id=derive_agent_uuid(tenant_id=run.tenant_id, ma_agent_id=grant.agent_id),
        chat_session_id=chat_id if isinstance(chat_id, str) else None,
        routine_id=named_uuid("routine_id"),
        execution_id=named_uuid("execution_id"),
        workflow_run_id=named_uuid("workflow_run_id"),
        requester_account_id=named_uuid("requester_account_id"),
        routine_started_private=private if type(private) is bool else None,
        hold=hold_from_claims(claims),
        foreign_home_id=home if isinstance(home, str) else None,
        no_confirmation_surface=claims.get("no_confirmation_surface") is True,
        action_step=claims.get(ACTION_STEP_CLAIM) is True,
        contained_claim=claim,
        contained_grant=grant,
        **token_fields(claims),
    )


def token_channel_id(auth: AuthIdentity) -> str | None:
    """The channel an agent key's calls run inside, or None.

    A key minted in a sealed channel, or in a channel its agent is pinned to,
    records that channel (`daimon.core.mcp_auth.coding_token_channel`), and
    its calls count as a turn there: the pin, the seal, the environment, the
    channel budget and usage attribution all see it. Every other caller (an
    unbound key, a chat turn, the hub, a CLI token) runs outside every channel.
    """
    return auth.bound_channel_id if auth.agent_id is not None else None


def resolve_role(role_str: str | None) -> Role:
    """Map the role claim string to a Role enum. Unknown/missing defaults to USER."""
    if role_str == Role.ADMIN.value:
        return Role.ADMIN
    return Role.USER
