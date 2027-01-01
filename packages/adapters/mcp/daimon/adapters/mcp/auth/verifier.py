"""DaimonJWTVerifier — FastMCP JWTVerifier subclass that adds account-existence
guard inside `verify_token` and stashes `tenant_id` in claims.

Why here rather than in FastMCP middleware: `AuthorizationError` raised from
`Middleware.on_request` is silently swallowed by FastMCP's tool-list / call
dispatch paths (`except AuthorizationError: continue`). The only wire-level
401/403 producer is `RequireAuthMiddleware`, which runs during verification.
So the only way to turn "unknown account" into a real HTTP 401 is to return
`None` from `verify_token` — which this subclass does.

Every failure mode (bad sig or expiry, malformed/missing sub, unknown
account, a revoked or refused token row) collapses to HTTP 401, and a refused
token row is also written to `security_audit_events`. An operator token's
admin check reads the account's stored role, which the account's next
platform turn refreshes, so a demoted admin's token keeps working until then
or until it expires; `daimon mcp revoke-token` stops it on its next request.

A coding key (an agent key made from the agent's "coding tools" button or the CLI;
``purpose="coding"`` on its row) is held to its holder's standing on every request,
bound to a channel or not: the account must still be a server admin by stored role,
or own the key's agent. Removing the owner, or an admin's stored-role demotion, stops
the key on its next request. Report seam tokens, provider-turn credentials and the
in-session chat credentials are not coding keys and are not held to this; they keep
the older rule that a channel-bound agent key needs an admin by stored role. A
registered agent key's `is_admin` and `internal` claims are dropped, so a hand-made
token never borrows an admin's tool surface from them: admin comes only from the
account's stored role.

An agent converted to another provider gets a new id; its token rows move with it, but
signed tokens keep the old id. Such a token is admitted when the row's agent names that
old id as its ``daimon_converted_from`` marker, and then acts as the current agent.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime

import structlog
from anthropic import AnthropicError, AsyncAnthropic
from daimon.core.coding_keys import holds_coding_key_standing
from daimon.core.config import McpSettings, Settings
from daimon.core.contained_run import parse_contained_claim, verified_grant
from daimon.core.defaults.metadata import MA_METADATA_KEY_CONVERTED_FROM
from daimon.core.features.snapshot import deployment_on
from daimon.core.mcp_auth import (
    CHAT_TOKEN_TTL,
    CONTAINED_CLAIM,
    CONTENT_FREE_CLAIM,
    chat_token_label,
    door_token_label,
    is_held_provider_row,
    provider_hold_refusal,
    receiver_session_token_label,
    registered_agent_claims_match,
)
from daimon.core.mcp_hold import HOLD_CLAIM, parse_hold_claim
from daimon.core.mcp_identity import DOOR_CLAIM, RECEIVER_SESSION_CLAIM, parse_session_receiver
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.domain import AccountIdentityRow, McpTokenRow, Role, is_personal_read_row
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.security_audit import append_event
from daimon.core.stores.workspace_move import matches_workspace_move
from fastmcp.server.auth import AccessToken, TokenVerifier
from fastmcp.server.auth.providers.jwt import JWTVerifier
from mux.contracts.errors import ProviderError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

# Claim keys only this verifier writes, from the token's registry row. Any
# value a token carries under them is dropped before verification.
CHAT_EXECUTION_CLAIM = "daimon_chat_execution"
TOKEN_KIND_CLAIM = "daimon_token_kind"
TOKEN_JTI_CLAIM = "daimon_token_jti"
TOKEN_LABEL_CLAIM = "daimon_token_label"
EVAL_ITEM_CLAIM = "daimon_eval_item"
SCOPES_CLAIM = "daimon_scopes"
FOREIGN_HOME_CLAIM = "daimon_foreign_home"
CONTAINED_GRANT_KEY = "daimon_verified_contained_grant"

#: The id an agent was converted from, read from its marker; None when it has none.
ConvertedFrom = Callable[[uuid.UUID, str], Awaitable[str | None]]


def agent_converted_from(
    client: AsyncAnthropic | None, sessionmaker: async_sessionmaker[AsyncSession]
) -> ConvertedFrom:
    """Read an agent's ``daimon_converted_from`` marker, as a Daimon record or on Claude."""

    async def read(tenant_id: uuid.UUID, agent_id: str) -> str | None:
        try:
            agent = await retrieve_agent(
                client,
                agent_id,
                scope=resource_scope(tenant_id=str(tenant_id)),
                records=sessionmaker,
            )
        except (AnthropicError, ProviderError):
            return None  # Unreadable: the token stays refused.
        marker = (agent.metadata or {}).get(MA_METADATA_KEY_CONVERTED_FROM)
        return marker if isinstance(marker, str) else None

    return read


REFUSAL_AUDIT_TOOL = "auth/verify"
"""The audit row's tool name for a refusal: the verifier never sees the tool."""


def is_coding_key(row: McpTokenRow) -> bool:
    """Whether the row is a coding key: an agent key a person made to drive an agent.

    The row's purpose says so. A purpose-less agent row (written by a process older
    than the column) counts as one unless it is plainly internal: a provider-turn
    surface or a chat credential's own label. Operator and CLI tokens never are.
    """
    if row.kind != "agent":
        return False
    if row.purpose is not None:
        return row.purpose == "coding"
    chat_labels = (chat_token_label(row.jti), chat_token_label(row.jti, held=True))
    return row.surface is None and row.label not in chat_labels


def _hold_refusal(
    row: McpTokenRow, *, hold_claim: object, vault_chat: bool, held_label: bool
) -> str | None:
    """Why a token's hold claim and its row disagree, or None when they agree.

    A held credential is a vault chat token whose row is bound to the channel the
    signed claim names: row and claim must say the same, so neither a claim
    forged on an unheld row nor a row bound without its claim counts. Nothing
    else may carry the claim, and a bound chat row is never admitted without it.

    A provider turn's held credential (`is_held_provider_row`) is the one other
    held binding, checked the same way; it is never a vault chat token.
    """
    if row.surface == "provider_turn":
        return provider_hold_refusal(row, hold_claim)
    if hold_claim is None:
        bound = vault_chat and (row.channel_id is not None or held_label)
        return "hold_claim_missing" if bound else None
    if not vault_chat or not held_label:
        return "hold_claim_unexpected"
    try:
        hold = parse_hold_claim(hold_claim)
    except ValueError:
        return "hold_claim_malformed"
    if (row.platform, row.channel_id) != (hold.platform, hold.channel_id):
        return "hold_binding_mismatch"
    return None


def ended_row(row: McpTokenRow, now: datetime) -> str | None:
    """Why a registry row admits nothing any more, or None while it is live."""
    if row.revoked_at is not None:
        return "revoked"
    if row.expires_at is not None and row.expires_at <= now:
        return "expired"
    return None


def token_row_refusal(
    row: McpTokenRow,
    *,
    claims: Mapping[str, object],
    identity: AccountIdentityRow,
    now: datetime,
    hold_claim: object = None,
    coding_key_standing: bool = False,
    receiver: str | None = None,
    dm_facts: bool = False,
) -> str | None:
    """Why a registry row does not admit this token, or None when it does.

    ``hold_claim`` is the signed hold claim the token carried, if any. A held
    chat token is admitted only when it matches the row's channel binding.

    ``coding_key_standing`` is `would_coding_key_pass`'s answer, read by the caller:
    the account is an admin by stored role or owns the row's agent. A coding key
    needs it (see the module docstring); no other token reads it.

    An operator token acts for a server admin, so the account must still be
    one by stored role, and must have the platform user id every billing and
    pin check keys on (a token without one would read as the deployment's
    own unbilled operator path).
    """
    if is_personal_read_row(row) or claims.get("kind") == "personal_read":
        return "personal_read_credential"
    if row.label == door_token_label(row.jti) or DOOR_CLAIM in claims:
        return "receiver_credential"
    if (ended := ended_row(row, now)) is not None:
        return ended
    raw_contained = claims.get(CONTAINED_CLAIM)
    if row.contained is not None or raw_contained is not None:
        parsed = parse_contained_claim(raw_contained)
        if parsed is None or verified_grant(parsed, row) is None:
            return "contained_binding_mismatch"
    if row.platform is not None and row.platform != identity.platform:
        return "platform_mismatch"  # a channel binding this deployment never minted
    held_receiver = row.label == receiver_session_token_label(row.jti, held=True)
    restricted = held_receiver or row.label == receiver_session_token_label(row.jti)
    if (restricted or RECEIVER_SESSION_CLAIM in claims) and (
        not restricted
        or row.kind != "agent"
        or row.purpose != "internal"
        or receiver is None
        or parse_session_receiver(claims.get(RECEIVER_SESSION_CLAIM)) != receiver
        or not isinstance(grant := claims.get("chat_session_id"), str)
        or not grant
    ):
        return "receiver_session_scope"
    held_label = row.kind == "agent" and (
        held_receiver or row.label == chat_token_label(row.jti, held=True)
    )
    provider_held = is_held_provider_row(row)
    vault_chat = not provider_held and (
        restricted or held_label or (row.kind == "agent" and row.label == chat_token_label(row.jti))
    )
    hold_refusal = _hold_refusal(
        row, hold_claim=hold_claim, vault_chat=vault_chat, held_label=held_label
    )
    if hold_refusal is not None:
        return hold_refusal
    if row.kind == "agent":
        if row.account_id != identity.account_id or row.tenant_id != identity.tenant_id:
            return "account_mismatch"
        chat = claims.get("chat_agent_id")
        if vault_chat:
            expiry, issued = claims.get("exp"), claims.get("iat")
            if (
                chat != row.agent_id
                or claims.get("agent_id") is not None
                or claims.get("internal") is not None
                or type(expiry) is not int
                or type(issued) is not int
                or row.expires_at is None
                or expiry != int(row.expires_at.timestamp())
                or not 0 < expiry - issued <= int(CHAT_TOKEN_TTL.total_seconds())
            ):
                return "chat_binding_mismatch"
        elif chat is not None:
            if row.scopes or not registered_agent_claims_match(
                row,
                claims,
                now=now,
                chat_execution=True,
                allow_session_grant=True,
                dm_facts=dm_facts,
            ):
                return "chat_binding_mismatch"
        elif claims.get("agent_id") != row.agent_id:
            return "agent_mismatch"
        if is_coding_key(row):
            if not coding_key_standing:
                return "not_admin_or_owner"
        elif (
            row.channel_id is not None
            and not vault_chat
            and not provider_held
            and row.contained is None
            and identity.role is not Role.ADMIN
        ):
            return "admin_required"
        return None
    if claims.get("kind") != row.kind:
        return "kind_mismatch"
    if row.account_id != identity.account_id or row.tenant_id != identity.tenant_id:
        return "account_mismatch"
    if row.kind == "cli":
        return None
    if identity.role is not Role.ADMIN:
        return "not_admin"
    if identity.platform_user_id is None:
        return "no_platform_user"
    if not row.scopes:
        return "no_scopes"
    return None


async def would_coding_key_pass(
    session: AsyncSession, row: McpTokenRow, *, identity: AccountIdentityRow | None = None
) -> bool:
    """Whether the row would pass the coding-key rule right now. Read-only.

    True for any row that is not a coding key. A coding key passes while its account
    is a server admin by stored role, is the CLI operator's own account (keys from
    `daimon mcp mint-agent-token`), or owns the key's agent. The verifier asks this
    on every request; run it over existing rows to see which keys a deploy would stop.
    Expiry, revocation and the other checks are `token_row_refusal`'s, not this.
    """
    if not is_coding_key(row):
        return True
    if row.agent_id is None:
        return False
    try:
        agent_id = uuid.UUID(row.agent_id)
    except ValueError:
        return False
    return await holds_coding_key_standing(
        session,
        tenant_id=row.tenant_id,
        account_id=row.account_id,
        agent_id=agent_id,
        identity=identity,
    )


def _token_diagnostics(claims: Mapping[str, object]) -> dict[str, object]:
    """Bounded, value-free telemetry; callers pass only verified claims."""
    issued = claims.get("iat")
    age_bucket = "unknown"
    if type(issued) is int:
        age = int(datetime.now(UTC).timestamp()) - issued
        if age < 0:
            age_bucket = "future"
        else:
            age_bucket = ">90d"
            for days, label in [(1, "<1d"), (7, "1-7d"), (30, "7-30d"), (90, "30-90d")]:
                if age < days * 86400:
                    age_bucket = label
                    break
    return {
        "age_bucket": age_bucket,
        "has_sub": "sub" in claims,
        "sub_is_str": isinstance(claims.get("sub"), str),
        "has_jti": "jti" in claims,
        "jti_is_str": isinstance(claims.get("jti"), str),
        "has_iat": "iat" in claims,
        "iat_is_int": type(issued) is int,
        "has_exp": "exp" in claims,
        "exp_is_int": type(claims.get("exp")) is int,
        "has_internal": "internal" in claims,
        "internal_true": claims.get("internal") is True,
        "has_chat_agent_id": "chat_agent_id" in claims,
        "has_agent_id": "agent_id" in claims,
        "has_kind": "kind" in claims,
    }


def _reject_token(reason: str, claims: Mapping[str, object] | None) -> None:
    diagnostics = {} if claims is None else _token_diagnostics(claims)
    structlog.get_logger(__name__).warning("mcp.token_rejected", reason=reason, **diagnostics)
    return None


def _unmarked(access: AccessToken | None) -> AccessToken | None:
    if access is not None and access.claims.get(CONTENT_FREE_CLAIM) is True:
        return None
    return access


async def verify_unmarked(auth: TokenVerifier, token: str) -> AccessToken | None:
    """For every route but Daimon's own MCP endpoint: a content-free credential is good only
    there."""
    return _unmarked(await auth.verify_token(token))


class DaimonJWTVerifier(JWTVerifier):
    """HS256 verifier + account-existence guard.

    On success, stashes `tenant_id` (from the account's DB row) into
    `AccessToken.claims` so downstream middleware can read it without a
    second DB query. A token with a jti must have a live registry row; its
    kind, jti, scopes (for an operator token) and bound channel (for an agent
    key minted in one) are stashed from the row.
    """

    def __init__(
        self,
        *,
        secret: bytes,
        sessionmaker: async_sessionmaker[AsyncSession],
        legacy_token_cutoff: datetime | None = None,
        allow_legacy_tokens: bool = False,
        converted_from: ConvertedFrom | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._converted_from = converted_from
        super().__init__(
            public_key=secret.decode(),
            algorithm="HS256",
        )
        # The dependency logs client_id/sub on expiry. Keep verification there,
        # but route every refusal through our value-free diagnostics instead.
        self.logger = logging.Logger(f"{__name__}.signature")
        self.logger.addHandler(logging.NullHandler())
        self.logger.propagate = False
        policy = McpSettings(
            legacy_token_cutoff=legacy_token_cutoff,
            allow_legacy_tokens=allow_legacy_tokens,
        )
        self._legacy_token_cutoff = int(
            (policy.legacy_token_cutoff or datetime.now(UTC)).timestamp()
        )
        self._allow_legacy_tokens = policy.allow_legacy_tokens
        self._sessionmaker = sessionmaker
        self._settings = settings

    async def verify_token(self, token: str) -> AccessToken | None:
        return await self._verify(token, receiver=None)

    async def verify_receiver_token(self, token: str, *, receiver: str) -> AccessToken | None:
        """Only the connector endpoint may supply a verified route name."""
        return _unmarked(await self._verify(token, receiver=receiver))

    async def _verify(self, token: str, *, receiver: str | None) -> AccessToken | None:
        def reject(reason: str, claims: Mapping[str, object]) -> None:
            # Receiver discovery can retry a revoked bearer. One short line per
            # rejection is enough to identify the failed check.
            return _reject_token(reason, claims if receiver is None else None)

        access = await super().verify_token(token)
        if access is None:
            return reject("signature_or_expiry", {})
        if RECEIVER_SESSION_CLAIM in access.claims and (
            receiver is None
            or parse_session_receiver(access.claims[RECEIVER_SESSION_CLAIM]) != receiver
            or not isinstance(access.claims.get("jti"), str)
        ):
            return reject("receiver_session_scope", access.claims)
        if access.claims.get("kind") == "personal_read":
            return reject("personal_read_credential", access.claims)
        # The hold claim is read once, then dropped with the other reserved keys:
        # it reaches the identity only through the row-checked copy set below.
        hold_claim = access.claims.pop(HOLD_CLAIM, None)
        # Only the registry row sets these, never a claim.
        for key in (
            CHAT_EXECUTION_CLAIM,
            TOKEN_KIND_CLAIM,
            TOKEN_JTI_CLAIM,
            TOKEN_LABEL_CLAIM,
            EVAL_ITEM_CLAIM,
            SCOPES_CLAIM,
            "bound_channel_id",
            "platform_role_ids",
            FOREIGN_HOME_CLAIM,
            CONTAINED_GRANT_KEY,
        ):
            access.claims.pop(key, None)
        sub = access.claims.get("sub")
        if not isinstance(sub, str):
            return reject("missing_subject", access.claims)
        try:
            account_id = uuid.UUID(sub)
        except ValueError:
            return reject("malformed_subject", access.claims)
        async with self._sessionmaker() as session:
            identity_row = await get_account_with_tenant(session, account_id=account_id)
            if identity_row is None:
                return reject("unknown_account", access.claims)
            row: McpTokenRow | None = None
            coding_key_standing = False
            jti = access.claims.get("jti")
            legacy_window = (
                self._allow_legacy_tokens
                and int(datetime.now(UTC).timestamp()) < self._legacy_token_cutoff
            )
            if isinstance(jti, str):
                if (
                    access.claims.get("chat_agent_id") is not None
                    and type(access.claims.get("exp")) is not int
                ):
                    return reject("chat_expiry_shape", access.claims)
                try:
                    jti_uuid = uuid.UUID(jti)
                except ValueError:
                    return reject("malformed_jti", access.claims)
                row = await get_mcp_token(session, jti=jti_uuid)
                if row is None:
                    return reject("unknown_jti", access.claims)
                coding_key_standing = await would_coding_key_pass(
                    session, row, identity=identity_row
                )
            elif DOOR_CLAIM in access.claims:
                return reject("receiver_credential", access.claims)
            elif "jti" in access.claims or access.claims.get("kind") is not None:
                return reject(
                    "malformed_registry_claims", access.claims
                )  # malformed registry ids never fall back to legacy auth
            elif "internal" in access.claims:
                return reject("unregistered_internal", access.claims)
            else:
                issued = access.claims.get("iat")
                if (
                    not legacy_window
                    or type(issued) is not int
                    or issued >= self._legacy_token_cutoff
                ):
                    return reject("unregistered_token", access.claims)
        if row is None:
            if hold_claim is not None:
                return reject("hold_claim_unexpected", access.claims)
            structlog.get_logger(__name__).warning(
                "mcp.legacy_token_admitted",
                reason="bounded_non_internal_rollout",
                **_token_diagnostics(access.claims),
            )
        if row is not None:
            refusal = token_row_refusal(
                row,
                claims=access.claims,
                identity=identity_row,
                now=datetime.now(UTC),
                hold_claim=hold_claim,
                coding_key_standing=coding_key_standing,
                receiver=receiver,
                dm_facts=deployment_on(self._settings, "provider_dm_signing", row.platform or "*"),
            )
            if refusal == "agent_mismatch" and await self._previous_agent_id(row, access.claims):
                # One hop only: a token from two conversions back stays refused.
                access.claims["agent_id"] = row.agent_id
                refusal = token_row_refusal(
                    row,
                    claims=access.claims,
                    identity=identity_row,
                    now=datetime.now(UTC),
                    hold_claim=hold_claim,
                    coding_key_standing=coding_key_standing,
                    receiver=receiver,
                    dm_facts=deployment_on(
                        self._settings, "provider_dm_signing", row.platform or "*"
                    ),
                )
            if refusal is not None:
                recorded = await self._audit_refusal(row, identity=identity_row, reason=refusal)
                if receiver is not None and not recorded:
                    return None  # The audit failure already logged this rejection.
                return reject(refusal, access.claims)
        if row is not None and row.kind == "agent" and "agent_id" in access.claims:
            # A registered external agent key never carries its own authority: admin
            # comes from the stored role only, whatever the signed claims say.
            for key in ("is_admin", "internal"):
                access.claims.pop(key, None)
        access.claims["tenant_id"] = str(identity_row.tenant_id)
        access.claims["role"] = identity_row.role.value
        # Server-set from the registry row's surface, never from the token or a label.
        access.claims["no_confirmation_surface"] = (
            row is not None and row.surface == "provider_turn"
        )
        access.claims["platform"] = identity_row.platform
        access.claims["external_id"] = identity_row.external_id
        if identity_row.platform_user_id is not None:
            access.claims["platform_user_id"] = identity_row.platform_user_id
        if identity_row.foreign_home_id is not None:
            # Read live from the principal, so a client is restricted on every call.
            access.claims[FOREIGN_HOME_CLAIM] = identity_row.foreign_home_id
        if row is not None:
            # This distinction is established only after validating the registry
            # binding. A signed claim alone cannot turn an external key into chat.
            access.claims[CHAT_EXECUTION_CLAIM] = (
                row.kind == "agent" and access.claims.get("chat_agent_id") is not None
            )
            access.claims[TOKEN_KIND_CLAIM] = row.kind
            access.claims[TOKEN_LABEL_CLAIM] = row.label
            access.claims[TOKEN_JTI_CLAIM] = str(row.jti)
            if claim := parse_contained_claim(access.claims.get(CONTAINED_CLAIM)):
                grant = verified_grant(claim, row)
                if grant is None:
                    return reject("contained_binding_mismatch", access.claims)
                # Keep the verified row binding intact across middleware and tools.
                access.claims[CONTAINED_GRANT_KEY] = grant
            if row.eval_item_id is not None:
                access.claims[EVAL_ITEM_CLAIM] = str(row.eval_item_id)
            if row.kind == "operator":
                access.claims[SCOPES_CLAIM] = list(row.scopes)
            if row.channel_id is not None:
                access.claims["bound_channel_id"] = row.channel_id
            if hold_claim is not None:
                # Checked against the row above: the only copy downstream may read.
                access.claims[HOLD_CLAIM] = hold_claim
        return access

    async def _previous_agent_id(self, row: McpTokenRow, claims: Mapping[str, object]) -> bool:
        """Recognize one workspace move or one provider conversion."""
        signed = claims.get("agent_id")
        if row.agent_id is None or not isinstance(signed, str):
            return False
        if row.purpose == "coding":
            async with self._sessionmaker() as session:
                if await matches_workspace_move(
                    session,
                    tenant_id=row.tenant_id,
                    signed_id=signed,
                    current_id=row.agent_id,
                    issued_at=row.created_at,
                ):
                    return True
        if self._converted_from is None:
            return False
        return await self._converted_from(row.tenant_id, row.agent_id) == signed

    async def _audit_refusal(
        self, row: McpTokenRow, *, identity: AccountIdentityRow, reason: str
    ) -> bool:
        """Record a refused registry row under its own tenant, never the token itself."""
        log = structlog.get_logger(__name__)
        same_account = identity.account_id == row.account_id
        try:
            async with self._sessionmaker.begin() as session:
                await append_event(
                    session,
                    tenant_id=row.tenant_id,
                    account_id=row.account_id,
                    agent_id=uuid.UUID(row.agent_id) if row.agent_id is not None else None,
                    platform=identity.platform if same_account else None,
                    platform_user_id=identity.platform_user_id if same_account else None,
                    tool_name=REFUSAL_AUDIT_TOOL,
                    operation=None,
                    outcome="denied",
                    reason=reason,
                    token_kind=row.kind,
                    token_jti=row.jti,
                )
        except Exception as exc:  # boundary: a lost audit row must not turn the 401 into a 500
            log.warning("security_audit.write_failed", error_type=type(exc).__name__)
            return False
        return True
