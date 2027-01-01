"""JWT minting and registry checks for daimon-mcp caller credentials.

Shared primitive between `daimon.core.mcp_vault.ensure_mcp_vault` and the
CLI's `daimon mcp mint-token` command — both need to sign, neither should
cross the core/adapter boundary to reach the FastMCP verifier.

Signing functions are pure; registered mint functions use the injected session.
The injected `now` keeps lifetimes deterministic in tests. Short-lived remote
credentials are read back before provider exposure.

Server-side verification lives in `daimon.adapters.mcp.auth.verifier`
(FastMCP's `JWTVerifier`, which is joserfc-backed). It owns tool authorization.

Historical internal credentials have no production minter and are rejected by
the verifier. Chat workers and CLI commands use registered mint functions.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import stat
import uuid
from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Final, Literal

import jwt as pyjwt
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.admin_actions import BILLING_PANEL_TOKEN_LABEL
from daimon.core.authz import (
    Action,
    AgentRef,
    Decision,
    Place,
    Subject,
    Surface,
    authorize,
    build_subject,
    build_turn_place,
)
from daimon.core.contained_run import (
    ContainedClaim,
    ContainedGrant,
    RunIdentity,
    contained_tool_policy,
    parse_contained_claim,
)
from daimon.core.execution_grant import WorkflowExecution, current_execution, routine_start_private
from daimon.core.mcp_hold import HOLD_CLAIM, hold_claim, parse_hold_claim
from daimon.core.mcp_identity import (
    RECEIVER_SESSION_CLAIM,
    RELAY_CLAIM,
    SESSION_KIND_CLAIM,
    RelayBinding,
    SessionKind,
    dm_routine_facts_shape,
    parse_door_binding,
    parse_session_receiver,
    routine_fire_ids_shape,
)
from daimon.core.operator_tokens import OperatorScope
from daimon.core.permissions import agent_permissions, effective_channel_rule
from daimon.core.session_seal import SEAL_CLAIM, parse_seal_claim, seal_claim
from daimon.core.stores.domain import (
    McpTokenPurpose,
    McpTokenRow,
    McpTokenSurface,
)
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Provider, Scope
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.profiles.gemini import INLINE_REUSE
from mux.profiles.openai import PERSISTENT_WORKSPACE
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.door_hosted import HostedCredential
    from daimon.core.door_registration import DoorRegistration
    from daimon.core.mcp_identity import DmRoutineRelay


def read_private_credential_bytes(path: Path) -> bytes:
    """Read bounded, explicitly owned credential bytes without following links."""
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_uid != os.getuid()
        ):
            raise ValueError("credential file must be private and owned")
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            raw = stream.read(16_385)
        if len(raw) > 16_384:
            raise ValueError("invalid credential")
        return raw
    finally:
        os.close(descriptor)


def read_private_credential(path: Path) -> str:
    """Read a bounded, explicitly owned bearer file without following links."""
    token = read_private_credential_bytes(path).decode().strip()
    if not token or any(ord(character) < 33 or ord(character) > 126 for character in token):
        raise ValueError("invalid credential")
    return token


# Only native session construction sets this explicit scope-bound grant. It is
# separate from ambient rendering/execution origins, including a parent worker.
_native_session_grant: ContextVar[tuple[Scope, str | None] | None] = ContextVar(
    "native_mcp_session_grant", default=None
)


@contextmanager
def native_mcp_session(scope: Scope, grant: str | None) -> Iterator[None]:
    """Install an isolated provider-session grant before native credential capture.

    A grant carries no origin authority until the prepared driver binds it.
    Explicit None masks inherited execution grants during child construction.
    """
    token = _native_session_grant.set((scope, grant))
    try:
        yield
    finally:
        _native_session_grant.reset(token)


async def resolve_agent_mcp_credential(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    path: Path,
    secret: bytes,
    scope: Scope,
    agent_id: uuid.UUID,
    destination: str,
    tools: tuple[str, ...],
    now: dt.datetime,
    chat_execution: bool,
    surface: McpTokenSurface | None = None,
    memory_read_only: bool | None = None,
) -> str:
    """Recheck registered caller authority and its exact remote catalogue before exposure.

    `surface` requires the credential's registry row to carry it (see
    `validate_agent_mcp_token`); an OpenAI/Gemini turn requires `provider_turn`.
    `memory_read_only` restamps the turn's origin (`bind_execution_session`)."""
    from daimon.core.mcp_oauth.discovery import list_mcp_tools
    from daimon.core.turn.ceiling import PINNED_CHAT_TOKEN_MAX_TTL_S

    token = read_private_credential(path)
    await validate_agent_mcp_token(
        sessionmaker,
        token=token,
        secret=secret,
        scope=scope,
        agent_id=agent_id,
        now=now,
        chat_execution=chat_execution,
        surface=surface,
        max_ttl_s=PINNED_CHAT_TOKEN_MAX_TTL_S,
    )
    if await list_mcp_tools(destination, token) != frozenset(tools):
        raise ValueError("target MCP catalogue differs from captured source")
    if chat_execution and (prepared_grant := _native_session_grant.get()) is not None:
        authorized, grant = prepared_grant
        if authorized != scope:
            raise ValueError("native MCP session grant has a foreign scope")
        if grant is None:
            return token
        claims = pyjwt.decode(token, secret, algorithms=["HS256"], options={"verify_exp": False})
        return pyjwt.encode({**claims, "chat_session_id": grant}, secret, algorithm="HS256")
    if chat_execution:
        token = await bind_execution_session(
            sessionmaker,
            token=token,
            secret=secret,
            scope=scope,
            agent_id=agent_id,
            now=now,
            memory_read_only=memory_read_only,
        )
    return token


async def bind_execution_session(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    token: str,
    secret: bytes,
    scope: Scope,
    agent_id: uuid.UUID,
    now: dt.datetime,
    memory_read_only: bool | None = None,
    requester_account_id: uuid.UUID | None = None,
) -> str:
    """Add the executing turn's origin as `chat_session_id`; unchanged outside a turn.

    `memory_read_only` restamps the origin as MA's own grant does (`turn.run`), so
    the MCP server reads a sealed or read-only provider turn's memory as read-only.
    `requester_account_id` marks a shared thread's turn (signed only with the grant).
    """
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.turn_origins import bind_origin_session, get_executing_origin
    from daimon.core.turn_origin import current_execution_origin_id

    origin_id = current_execution_origin_id.get()
    if origin_id is not None:
        claims = pyjwt.decode(token, secret, algorithms=["HS256"], options={"verify_exp": False})
        # Send-time native runtimes resolve inside the executing turn.
        # run_prepared_turn exposes execution_origin only inside the acquired
        # lease; its execution cleanup also revokes this origin-unique grant.
        # Derive a grant from that trusted context, keeping the SAME registry
        # owner, expiry and revocation as the validated source credential.
        async with sessionmaker.begin() as db:
            origin = await get_executing_origin(
                db,
                origin_id=origin_id,
                tenant_id=uuid.UUID(scope.tenant_id),
                account_id=uuid.UUID(scope.account_id),
                now=now,
            )
            if (
                origin is None
                or derive_agent_uuid(
                    tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id
                )
                != agent_id
            ):
                raise ValueError("native MCP origin has no executing session grant")
            await bind_origin_session(
                db,
                origin_id=origin_id,
                chat_session_id=str(origin_id),
                memory_read_only=memory_read_only,
            )
        claims["chat_session_id"] = str(origin_id)
        if requester_account_id is not None:
            claims["requester_account_id"] = str(requester_account_id)
        token = pyjwt.encode(claims, secret, algorithm="HS256")
    return token


def mint_jwt(
    *,
    account_id: uuid.UUID,
    secret: bytes,
    now: dt.datetime,
    agent_id: uuid.UUID | None = None,
    is_admin: bool = False,
    jti: uuid.UUID | None = None,
    expires_at: dt.datetime | None = None,
    chat_agent_id: uuid.UUID | None = None,
    slack_turn_context_id: uuid.UUID | None = None,
    routine_id: uuid.UUID | None = None,
    execution_id: uuid.UUID | None = None,
    routine_started_private: bool | None = None,
    chat_session_id: str | None = None,
    session_kind: SessionKind | None = None,
    receiver_name: str | None = None,
    hold: TurnHold | None = None,
    relay: RelayBinding | None = None,
    anthropic_disabled: bool = False,
    seal_ids: Collection[str] = (),
    workflow_run_id: uuid.UUID | None = None,
    host_builtins: bool = False,
    isolated: bool = False,
    content_free: bool = False,
) -> str:
    """Sign `{sub: <account_uuid>, iat: <unix ts>}` HS256 with `secret`.

    This low-level compatibility signer never emits the ``internal`` claim.
    Registered chat minting supplies both a jti and expiry, so a vault token
    cannot be treated as a trusted internal token
    by the MCP admin gate. Admin elevation for Discord tokens
    comes exclusively from the live DB ``role`` re-read by the verifier each turn.

    - ``sub`` is the string form of the account UUID (stable across principal renames).
    - ``iat`` is ``int(now.timestamp())`` (UTC assumed; caller owns tz).
    - Registry-backed callers supply ``jti`` and ``expires_at``; vault chat always does.
    - Role is resolved live from the DB on each request.
    - When ``agent_id`` is supplied, the optional ``"agent_id"`` claim is added
      Used by the MCP ``get_cli_token`` tool to mint per-service tokens
      scoped to the agent without trusting tool-supplied parameters.
    - ``chat_agent_id`` identifies the agent executing an ordinary chat session
      without selecting the restricted external agent-chat tool surface.
    - ``chat_session_id`` binds origin use to one isolated provider session.
    - ``receiver_name`` limits that credential to one signed receiver's connector address.
    - ``slack_turn_context_id`` is an execution grant used only by isolated Slack
      DM session credentials. Readers require the matching live tenant/account row.
    - ``hold`` signs the channel a held turn is kept to (`daimon.core.mcp_hold`).
      The MCP server honours it only when the registry row names the same channel.
    - ``seal_ids`` signs a self-hosted turn's seals (`SEAL_CLAIM`).
    - ``host_builtins`` signs `HOST_BUILTINS_CLAIM`, as on a provider turn's credential.
    - ``isolated`` signs `ISOLATED_CLAIM`, as on a provider turn's credential.
    - ``relay`` binds a signed-identity relay credential to its session
      (`daimon.core.mcp_identity.RelayBinding`); only the relay reads it.
    - When ``is_admin`` is ``True``, an ``"is_admin": True`` claim is added
      Omitted when ``False`` to keep non-admin tokens minimal. Note: the MCP
      admin gate only trusts ``is_admin`` when the token also carries ``internal=True``
      (historical unregistered internal tokens are refused by the verifier), so a
      Discord vault token's baked
      ``is_admin`` claim alone never elevates a non-admin caller.
    """
    claims: dict[str, str | int | bool | dict[str, str | bool] | dict[str, str] | list[str]] = {
        "sub": str(account_id),
        "iat": int(now.timestamp()),
    }
    if (jti is None) != (expires_at is None):
        raise ValueError("registered tokens require both jti and expiry")
    if jti is not None and expires_at is not None:
        if expires_at <= now:
            raise ValueError("token expiry must be in the future")
        claims["jti"] = str(jti)
        claims["exp"] = int(expires_at.timestamp())
    if agent_id is not None:
        claims["agent_id"] = str(agent_id)
    if chat_agent_id is not None:
        claims["chat_agent_id"] = str(chat_agent_id)
    if slack_turn_context_id is not None:
        claims["slack_turn_context_id"] = str(slack_turn_context_id)
    if routine_started_private is not None and (routine_id is None or execution_id is None):
        raise ValueError("a routine start kind needs a routine execution")
    if routine_id is not None and execution_id is not None:
        claims["routine_id"] = str(routine_id)
        claims["execution_id"] = str(execution_id)
        if routine_started_private is not None:
            claims[ROUTINE_STARTED_PRIVATE_CLAIM] = routine_started_private
    elif workflow_run_id is not None and execution_id is not None:
        claims["workflow_run_id"] = str(workflow_run_id)
        claims["execution_id"] = str(execution_id)
    if content_free:
        if workflow_run_id is None or execution_id is None:
            raise ValueError("a content-free token needs its workflow step")
        claims[CONTENT_FREE_CLAIM] = True
    if chat_session_id is not None:
        claims["chat_session_id"] = chat_session_id
        if session_kind is not None:
            claims[SESSION_KIND_CLAIM] = session_kind
    if receiver_name is not None:
        if (
            parse_session_receiver(receiver_name) is None
            or not chat_session_id
            or chat_agent_id is None
            or agent_id is not None
            or jti is None
        ):
            raise ValueError("invalid receiver session credential")
        claims[RECEIVER_SESSION_CLAIM] = receiver_name

    if hold is not None:
        claims[HOLD_CLAIM] = hold_claim(hold)
    if relay is not None:
        claims[RELAY_CLAIM] = relay.claim()
    if seal_ids:
        claims[SEAL_CLAIM] = seal_claim(seal_ids)
    if anthropic_disabled:
        claims["anthropic_disabled"] = True
    if host_builtins:
        claims[HOST_BUILTINS_CLAIM] = True
    if isolated:
        claims[ISOLATED_CLAIM] = True
    if is_admin:
        claims["is_admin"] = True
    return pyjwt.encode(claims, secret, algorithm="HS256")


# One hour covers the existing 45-minute turn ceiling plus vault propagation.
CHAT_TOKEN_TTL = dt.timedelta(hours=1)
CHAT_TOKEN_REFRESH_MARGIN = dt.timedelta(minutes=50)
CHAT_TOKEN_LABEL_PREFIX = "vault-chat:"
DOOR_TOKEN_LABEL_PREFIX: Final = "vault-door:"
EPHEMERAL_TOKEN_RETENTION = dt.timedelta(days=1)


#: A held chat token's own label. The verifier before held credentials existed
#: knows only `vault-chat:`; under any other label it re-checks the token as a
#: remote credential, whose exact four-claim shape a vault token never has, so
#: it refuses a held token instead of admitting it as an unheld chat credential.
HELD_CHAT_TOKEN_LABEL_PREFIX = "vault-chat-held:"
RECEIVER_SESSION_TOKEN_LABEL_PREFIX: Final = "vault-chat-receiver:"
HELD_RECEIVER_SESSION_TOKEN_LABEL_PREFIX: Final = "vault-chat-receiver-held:"


#: Registry label of a per-turn credential minted for a Gemini agent-template turn.
NO_CONFIRMATION_LABEL = "gemini-agent-turn"

#: The registry label identifies ordinary OpenAI template credentials.
OPENAI_TEMPLATE_MCP_LABEL = "openai-agent-turn"

#: What only an agent template's own turn is labelled: such a turn may reach a server Daimon
#: signs for. `mint_agent_mcp_token` gives these to no other credential.
TEMPLATE_TURN_LABELS: Final = frozenset({NO_CONFIRMATION_LABEL, OPENAI_TEMPLATE_MCP_LABEL})
#: The provider each of them says the turn runs on.
TEMPLATE_TURN_PROVIDERS: Final[Mapping[str, Provider]] = {
    NO_CONFIRMATION_LABEL: INLINE_REUSE.provider,
    OPENAI_TEMPLATE_MCP_LABEL: PERSISTENT_WORKSPACE.provider,
}

#: The same for an operator's own pinned deployment, which is no template: it mints one only
#: where its file can't carry the turn (`template_mcp.needs_turn_credential`).
GEMINI_PINNED_MCP_LABEL: Final = "gemini-pinned-turn"
OPENAI_PINNED_MCP_LABEL: Final = "openai-pinned-turn"


#: Registry label prefix of a short-lived internal credential the server itself
#: uses (a tool list read for a viewer); swept with the chat tokens once expired.
INTERNAL_TOKEN_LABEL_PREFIX = "internal:"


def internal_token_label(jti: uuid.UUID) -> str:
    return f"{INTERNAL_TOKEN_LABEL_PREFIX}{jti}"


#: The eval item each internal credential minted in this context answers for. Set by the
#: eval runner around an item; the row keeps it and the verifier signs nothing from tokens.
current_eval_item: ContextVar[uuid.UUID | None] = ContextVar("eval_item", default=None)


def chat_token_label(jti: uuid.UUID, *, held: bool = False) -> str:
    """Bind the registry discriminator to a generated id, leaving user labels free."""
    prefix = HELD_CHAT_TOKEN_LABEL_PREFIX if held else CHAT_TOKEN_LABEL_PREFIX
    return f"{prefix}{jti}"


def receiver_session_token_label(jti: uuid.UUID, *, held: bool = False) -> str:
    # Older verifiers must refuse this row even though they ignore the new claim.
    prefix = (
        HELD_RECEIVER_SESSION_TOKEN_LABEL_PREFIX if held else RECEIVER_SESSION_TOKEN_LABEL_PREFIX
    )
    return f"{prefix}{jti}"


@dataclass(frozen=True, slots=True)
class DoorAuthority:
    registration: DoorRegistration
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    relay: RelayBinding
    hold: TurnHold | None
    seal_ids: frozenset[str]


@dataclass(frozen=True, slots=True)
class DoorTokenFacts:
    authority: DoorAuthority
    jti: uuid.UUID
    expires_at: dt.datetime


@dataclass(frozen=True, slots=True)
class SessionCredential:
    """A Managed Agents session's ordinary credential, once the token verifier has admitted it,
    or that of a room routine's or workflow step's turn on another `provider`.

    It names a person, an agent and a session's grant. The rest of a `DoorAuthority` (the
    session row, the agent's name and the seals) comes from the running turn, so this
    cannot be one.
    """

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    grant: str
    hold: TurnHold | None
    jti: uuid.UUID
    expires_at: dt.datetime
    asker_user_id: str | None
    session_kind: SessionKind | None = None
    routine_execution: tuple[uuid.UUID, uuid.UUID] | None = None
    routine_started_private: bool | None = None
    workflow_execution: WorkflowExecution | None = None
    provider: Provider = MANAGED_AGENTS.provider
    connection: bool = False
    seal_ids: frozenset[str] = frozenset()
    """The call came through the server's connection. The person's reach, the agent's setting and
    the room have let it through, so nothing has to be attached to the session."""
    by_rule: bool = False
    """An admin gave the tool full access, so the change needs no press on a card."""
    action_step: bool = False
    """A workflow's running Action holds it for one call (`ACTION_STEP_CLAIM`): it has no
    session, and `workflow_execution` names the step itself, not a lane's grant."""

    @property
    def unattended(self) -> bool:
        """A routine or a workflow's step made this call, not a person's turn."""
        return self.routine_execution is not None or self.workflow_execution is not None


class _InvalidDoorCredential(ValueError):
    """A failed authority or registry predicate."""


def door_token_label(jti: uuid.UUID) -> str:
    return f"{DOOR_TOKEN_LABEL_PREFIX}{jti}"


async def check_door_authority(
    session: AsyncSession, *, settings: Settings, authority: DoorAuthority
) -> None:
    await check_door_authority_fields(
        session,
        settings=settings,
        registration=authority.registration,
        tenant_id=authority.tenant_id,
        account_id=authority.account_id,
        hold=authority.hold,
        seal_ids=authority.seal_ids,
        relay=authority.relay,
    )


async def check_door_authority_fields(
    session: AsyncSession,
    *,
    settings: Settings,
    registration: DoorRegistration,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    hold: TurnHold | None,
    seal_ids: frozenset[str],
    relay: RelayBinding | None = None,
) -> None:
    """The registration and account rule shared by session and hosted run credentials."""
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.evals.eval_tenant import is_eval_tenant
    from daimon.core.stores.accounts import get_account_with_tenant

    if registration not in eligible_door_registrations(settings):
        raise _InvalidDoorCredential("receiver registration is ineligible")
    declaration = next(
        door for door in settings.mcp_identity.doors if door.name == registration.name
    )
    try:
        if (
            (relay is not None and parse_door_binding(relay.claim()) != relay)
            or (hold is not None and parse_hold_claim(hold_claim(hold)) != hold)
            or (seal_ids and parse_seal_claim(seal_claim(seal_ids)) != seal_ids)
        ):
            raise ValueError
    except (TypeError, ValueError):
        raise _InvalidDoorCredential("invalid receiver restrictions") from None
    identity = await get_account_with_tenant(session, account_id=account_id)
    if (
        identity is None
        or identity.tenant_id != tenant_id
        or is_eval_tenant(identity.tenant_id)
        or declaration.workspaces != frozenset({f"{identity.platform}:{identity.external_id}"})
        or (hold is not None and hold.platform != identity.platform)
    ):
        raise _InvalidDoorCredential("receiver account does not match registration")


def _live_agent_row(
    row: McpTokenRow,
    *,
    authority: DoorAuthority | SessionCredential | HostedCredential,
    jti: uuid.UUID,
) -> bool:
    """What the registry must say about either credential."""
    hold = authority.hold
    return (
        row.revoked_at is None
        and row.jti == jti
        and row.account_id == authority.account_id
        and row.tenant_id == authority.tenant_id
        and row.agent_id == str(authority.agent_id)
        and row.kind == "agent"
        and row.purpose == "internal"
        and not row.scopes
        and row.eval_item_id is None
        and (
            (row.platform, row.channel_id)
            == ((None, None) if hold is None else (hold.platform, hold.channel_id))
            or (
                hold is None
                and row.contained is not None
                and row.surface == "provider_turn"
                and row.platform is not None
                and row.channel_id is not None
            )
        )
    )


def live_session_token_row(
    row: McpTokenRow,
    *,
    authority: DoorAuthority | SessionCredential | HostedCredential,
    jti: uuid.UUID,
    expires_at: dt.datetime,
) -> bool:
    return (
        _live_agent_row(row, authority=authority, jti=jti)
        and (
            not isinstance(authority, SessionCredential)
            or TEMPLATE_TURN_PROVIDERS.get(row.label or "", MANAGED_AGENTS.provider)
            == authority.provider
        )
        and row.renewal_root is None
        and row.expires_at is not None
        and expires_at <= row.expires_at
    )


async def session_door_facts(
    session: AsyncSession,
    *,
    settings: Settings,
    registration: DoorRegistration,
    credential: SessionCredential,
    agent_name: str,
    session_key: uuid.UUID,
    seal_ids: frozenset[str],
) -> DoorTokenFacts | None:
    """Resolve the receiver authority for an admitted session credential."""
    authority = DoorAuthority(
        registration=registration,
        tenant_id=credential.tenant_id,
        account_id=credential.account_id,
        agent_id=credential.agent_id,
        relay=RelayBinding(agent_name=agent_name, session_key=session_key, grant=credential.grant),
        hold=credential.hold,
        seal_ids=seal_ids,
    )
    try:
        await check_door_authority(session, settings=settings, authority=authority)
    except _InvalidDoorCredential:
        return None
    return DoorTokenFacts(authority, credential.jti, credential.expires_at)


def _monotonic() -> float:
    return asyncio.get_running_loop().time()


async def confirm_door_token_in(
    session: AsyncSession,
    *,
    settings: Settings,
    facts: DoorTokenFacts,
) -> float | None:
    from daimon.core.stores import mux_state
    from daimon.core.stores.mcp_tokens import read_locked_door_token

    try:
        with session.no_autoflush:
            row = await read_locked_door_token(session, jti=facts.jti)
            if row is None:
                return None

            await check_door_authority(session, settings=settings, authority=facts.authority)

            sampled_at = _monotonic()
            checked_at = await mux_state.database_clock(session)
            live = live_session_token_row(
                row, authority=facts.authority, jti=facts.jti, expires_at=facts.expires_at
            )
            if not live or row.renewal_root is not None or checked_at >= facts.expires_at:
                return None

            deadline = sampled_at + (facts.expires_at - checked_at).total_seconds()
            return deadline if _monotonic() < deadline else None
    except _InvalidDoorCredential:
        return None


async def mint_chat_mcp_token(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    secret: bytes,
    now: dt.datetime,
    slack_turn_context_id: uuid.UUID | None = None,
    chat_session_id: str | None = None,
    session_kind: SessionKind | None = None,
    receiver_name: str | None = None,
    routine_execution: tuple[uuid.UUID, uuid.UUID] | None = None,
    routine_started_private: bool | None | Literal["from_fire"] = "from_fire",
    hold: TurnHold | None = None,
    relay: RelayBinding | None = None,
    ttl: dt.timedelta = CHAT_TOKEN_TTL,
    anthropic_disabled: bool = False,
    seal_ids: Collection[str] = (),
    eval_item_id: uuid.UUID | None = None,
    host_builtins: bool = False,
    workflow_execution: WorkflowExecution | None = None,
    isolated: bool = False,
    content_free: bool = False,
) -> tuple[str, uuid.UUID, dt.datetime]:
    """Register one expiring ordinary-chat credential with the existing token owner.

    An agent-kind row binds the executing agent, but the JWT deliberately uses
    chat_agent_id rather than the restricted external agent-chat agent_id claim.
    Old tokens remain independently revocable until their bounded expiry; rotating
    a shared vault does not revoke credentials of an already-running turn.
    Self-hosted callers sign the Anthropic prohibition into the credential so it
    remains enforceable even if the underlying agent record is later removed.
    They also sign ``host_builtins``, an agent step's ``workflow_execution`` and a fire's
    ``routine_execution``, as `mint_agent_mcp_token` does for a provider turn. ``isolated`` is
    signed for any caller.

    A ``hold`` binds the credential to one channel twice: the row records its
    ``platform`` and ``channel_id`` (the verifier reads them live), and the JWT
    carries the signed claim. The client flag lives only in the claim. The
    verifier admits the token only when the two agree, so neither a row edit nor
    a forged claim alone widens or narrows it.
    """
    from daimon.core.stores.accounts import get_account_with_tenant
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    identity = await get_account_with_tenant(session, account_id=account_id)
    if identity is None:
        raise ValueError("chat credential requires a live account")
    jti = uuid.uuid4()
    if ttl <= dt.timedelta(0):
        raise ValueError("chat token TTL must be positive")
    expires_at = now + ttl
    await create_mcp_token_row(
        session,
        jti=jti,
        account_id=account_id,
        tenant_id=identity.tenant_id,
        agent_id=str(agent_id),
        label=(
            chat_token_label(jti, held=hold is not None)
            if receiver_name is None
            else receiver_session_token_label(jti, held=hold is not None)
        ),
        purpose="internal",
        created_at=now,
        expires_at=expires_at,
        platform=None if hold is None else hold.platform,
        channel_id=None if hold is None else hold.channel_id,
        eval_item_id=eval_item_id or current_eval_item.get(),
    )
    execution = (
        workflow_execution
        or routine_execution
        or (current_execution.get() if chat_session_id else None)
    )
    run = isinstance(execution, WorkflowExecution)
    if content_free and not run:
        raise ValueError("a content-free token needs its workflow step")
    # Explicit None keeps an older vault's credential claim-free during refresh.
    started_private = (
        (routine_start_private(execution) if not run else None)
        if routine_started_private == "from_fire"
        else routine_started_private
    )
    token = mint_jwt(
        routine_id=execution[0] if execution and not run else None,
        routine_started_private=started_private,
        workflow_run_id=execution[0] if execution and run else None,
        execution_id=execution[1] if execution else None,
        account_id=account_id,
        chat_agent_id=agent_id,
        anthropic_disabled=anthropic_disabled,
        host_builtins=host_builtins,
        isolated=isolated,
        content_free=content_free,
        secret=secret,
        now=now,
        slack_turn_context_id=slack_turn_context_id,
        chat_session_id=chat_session_id,
        session_kind=session_kind,
        receiver_name=receiver_name,
        hold=hold,
        relay=relay,
        jti=jti,
        expires_at=expires_at,
        seal_ids=seal_ids,
    )
    return token, jti, expires_at


async def mint_agent_mcp_token(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    label: str | None,
    secret: bytes,
    now: dt.datetime,
    ttl_days: int = 90,
    platform: str | None = None,
    channel_id: str | None = None,
    chat_execution: bool = False,
    surface: McpTokenSurface | None = None,
    purpose: McpTokenPurpose | None = None,
    jti: uuid.UUID | None = None,
    client: str | None = None,
    hold: TurnHold | None = None,
    slack_turn_context_id: uuid.UUID | None = None,
    seal_ids: Collection[str] = (),
    host_builtins: bool = False,
    eval_item_id: uuid.UUID | None = None,
    workflow_execution: WorkflowExecution | None = None,
    action_step: bool = False,
    isolated: bool = False,
    routine_fire: tuple[uuid.UUID, uuid.UUID] | None = None,
    template_turn: bool = False,
    settings: Settings | None = None,
    dm_routine_relay: DmRoutineRelay | None = None,
    dm_owner: str | None = None,
    private_kind: bool = False,
    contained_grant: ContainedGrant | None = None,
    contained_id: uuid.UUID | None = None,
    content_free: bool = False,
) -> str:
    """Mint a long-lived, revocable, agent-scoped MCP JWT.

    Writes an mcp_tokens row (jti registry) then signs a token carrying
    exactly {sub, agent_id, jti, exp} — no role, no tenant_id. Explicit
    ``chat_execution`` instead signs ``chat_agent_id`` and limits its lifetime
    by surface: a provider turn can last 46 minutes. Pinned file validation
    limits the original lifetime to 15 minutes.
    Existing external agent credentials retain ``agent_id`` and their narrower
    surface; callers must validate the expected mode before provider exposure.
    The verifier re-derives role and tenant from the DB on each request.

    `agent_id` is the derived per-agent UUID (derive_agent_uuid output).
    It is stringified into both the row column and the `agent_id` claim.

    `now` and `secret` are injected per guideline:architecture — no globals,
    no datetime.now() inside core logic.

    A template turn with DM credentials enabled carries an opened owner's DM facts only
    when its relay names this routine fire and its owner. The private kind needs both
    those facts and the caller's eligible private-kind decision.

    `ttl_days` defaults to 90 days (long-lived, revoked via revoke_mcp_token
    rather than token rotation).

    `platform` and `channel_id` bind the token to the channel it was minted in
    (`coding_token_channel`). They live on the row only, never in the JWT, so
    the verifier reads the binding from the database like the revocation.

    `surface="provider_turn"` registers a chat-execution credential for an
    OpenAI or Gemini turn, which has no confirmation card: the server refuses
    every confirmation-gated or publishing tool for it. Registry-only, never a
    claim, so the token's exact claim shape is unchanged.

    ``purpose`` says what the key is for (row only, never a claim). A ``coding``
    key (the default) is held by the verifier to its holder's current role or
    ownership on every request, and the key list shows it. Other mints say what
    they are: a ``report`` seam token, or an ``internal`` short-lived credential
    (a chat-execution or provider-turn credential is always ``internal``).

    ``jti`` lets a caller name the token in its label (`internal_token_label`).

    ``client`` names the coding tool a coding key is for (row only, for listings).

    ``eval_item_id`` binds the row to an eval item (row only); an internal credential
    takes `current_eval_item` when none is given.

    A provider-turn credential carries its turn's flags as MA's chat credential
    does (`mint_chat_mcp_token`): a ``hold`` binds the row to the held channel
    under the held label and signs `HOLD_CLAIM`, and ``slack_turn_context_id`` is
    signed as its own claim, and ``seal_ids`` as `SEAL_CLAIM`: the server reads
    sealed sessions inside those ids only. ``host_builtins`` signs
    `HOST_BUILTINS_CLAIM`: an unattended turn may use host built-ins only with it.
    ``workflow_execution`` signs an agent step's run and lane grant as MA's chat
    credential does, so the server and relay apply that step's decider and claims;
    ``action_step`` marks its execution as an Action step's one call
    (`ACTION_STEP_CLAIM`). ``isolated`` signs `ISOLATED_CLAIM`: an isolated agent's turn.
    ``routine_fire`` signs the routine and the execution of the fire the turn runs in, as
    MA's chat credential does, so the server knows a routine's run for one. Nothing else may
    carry any of them.

    ``template_turn`` says an agent template's own turn mints this, under one of
    `TEMPLATE_TURN_LABELS`, and nothing else may take such a label: a server Daimon signs
    for opens on it.
    """
    # Registered chat execution retains the ordinary chat surface. External
    # agent keys keep their existing restricted agent-chat surface. The signed
    # identity claim selects the mode; both modes use the same registry owner.
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.mcp_tokens import create_mcp_token_row
    from daimon.core.turn.ceiling import (
        PINNED_CHAT_TOKEN_MAX_TTL_S,
        PROVIDER_TURN_TOKEN_MAX_TTL_S,
    )

    if template_turn != (label in TEMPLATE_TURN_LABELS):
        raise ValueError("only an agent template's own turn takes a template's label")
    if (contained_grant is None) != (contained_id is None):
        raise ValueError("a contained grant and run id are required together")
    if contained_grant is not None and (
        not contained_grant.agent_id
        or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=contained_grant.agent_id) != agent_id
    ):
        raise ValueError("a contained grant must name this agent")
    if contained_grant is not None and contained_grant.daimon_tools and not contained_grant.own_url:
        raise ValueError("a contained grant needs its server address")
    if contained_grant is not None and (
        not chat_execution or surface != "provider_turn" or host_builtins
    ):
        raise ValueError("a contained run needs a provider turn without host built-ins")
    if contained_grant is not None and not contained_tool_policy(contained_grant):
        raise ValueError("an empty contained grant has no credential")
    if (
        contained_grant is not None
        and contained_grant.kind in {"private_job", "watch_report"}
        and workflow_execution is not None
    ):
        raise ValueError("a contained private job or watch carries no workflow step")
    if (
        contained_grant is not None
        and contained_grant.kind == "private_job"
        and (
            routine_fire is None
            or routine_fire[1] != contained_id
            or routine_start_private(routine_fire) is not True
        )
    ):
        raise ValueError("a contained private job needs its own private routine fire")
    contained_record = None if contained_grant is None else contained_grant.to_record()
    max_ttl_s = (
        PROVIDER_TURN_TOKEN_MAX_TTL_S if surface == "provider_turn" else PINNED_CHAT_TOKEN_MAX_TTL_S
    )
    if chat_execution and not 0 < ttl_days * 86400 <= max_ttl_s:
        raise ValueError(f"registered chat execution requires a TTL of at most {max_ttl_s} seconds")
    if surface is not None and not chat_execution:
        raise ValueError("a provider-turn surface is a chat-execution credential")
    internal = chat_execution or surface is not None
    if purpose is None:
        purpose = "internal" if internal else "coding"
    if internal and purpose != "internal":
        raise ValueError("a chat-execution or provider-turn credential is internal")
    assert (platform is None) == (channel_id is None), "a channel binding needs both"
    if (
        hold is not None
        or slack_turn_context_id is not None
        or seal_ids
        or host_builtins
        or isolated
        or workflow_execution is not None
        or routine_fire is not None
    ) and surface != "provider_turn":
        raise ValueError("only a provider-turn credential carries turn flags")
    if workflow_execution is not None and routine_fire is not None:
        raise ValueError("a turn runs in a routine's fire or a workflow's step, never both")
    if content_free and workflow_execution is None:
        raise ValueError("a content-free token needs its workflow step")
    from daimon.core.features.snapshot import deployment_on

    dm_facts: dict[str, str | bool] | None = None
    if (
        deployment_on(settings, "provider_dm_signing", "*")
        and label in TEMPLATE_TURN_LABELS
        and hold is None
        and dm_routine_relay is not None
        and dm_routine_relay.routine_id is not None
        and dm_routine_relay.channel is not None
    ):
        relay = dm_routine_relay
        if (
            routine_fire is None
            or relay.routine_id != routine_fire[0]
            or relay.execution != routine_fire[1]
            or relay.owner != dm_owner
        ):
            raise ValueError("DM relay differs from the routine fire or its owner")
        dm_facts = {
            "owner": relay.owner,
            "channel": relay.channel or "",
            "revision": relay.revision or "",
        }
        if not dm_routine_facts_shape(dm_facts):
            raise ValueError("DM relay has invalid facts")
    jti = jti or uuid.uuid4()
    if hold is not None:
        if platform is not None:
            raise ValueError("a held credential is bound to its hold's channel")
        label, platform, channel_id = (
            chat_token_label(jti, held=True),
            hold.platform,
            hold.channel_id,
        )
    contained_run = (
        None
        if contained_grant is None or contained_id is None
        else RunIdentity(
            contained_grant.kind,
            contained_id,
            tenant_id,
            account_id,
            contained_grant.agent_id,
            channel_id,
            platform,
        )
    )
    contained_claim = (
        None
        if contained_grant is None or contained_run is None
        else ContainedClaim.of(contained_grant, contained_run)
    )
    expires_at = now + dt.timedelta(days=ttl_days)
    await create_mcp_token_row(
        session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(agent_id),
        label=label,
        created_at=now,
        expires_at=expires_at,
        platform=platform,
        channel_id=channel_id,
        surface=surface,
        contained=contained_record,
        purpose=purpose,
        client=client,
        eval_item_id=eval_item_id or (current_eval_item.get() if internal else None),
    )
    claims: dict[str, str | int | bool | dict[str, str | bool] | list[str]] = {
        "sub": str(account_id),
        "chat_agent_id" if chat_execution else "agent_id": str(agent_id),
        "jti": str(jti),
        "exp": int(expires_at.timestamp()),
    }
    if hold is not None:
        claims[HOLD_CLAIM] = hold_claim(hold)
    if slack_turn_context_id is not None:
        claims["slack_turn_context_id"] = str(slack_turn_context_id)
    if seal_ids:
        claims[SEAL_CLAIM] = seal_claim(seal_ids)
    if host_builtins:
        claims[HOST_BUILTINS_CLAIM] = True
    if isolated:
        claims[ISOLATED_CLAIM] = True
    if contained_claim is not None:
        claims[CONTAINED_CLAIM] = contained_claim.as_dict()
    if workflow_execution is not None:
        claims["workflow_run_id"] = str(workflow_execution.run_id)
        claims["execution_id"] = str(workflow_execution.execution_id)
        if content_free:
            claims[CONTENT_FREE_CLAIM] = True
        if action_step:
            claims[ACTION_STEP_CLAIM] = True
    if routine_fire is not None:
        claims["routine_id"], claims["execution_id"] = map(str, routine_fire)
        if (private := routine_start_private(routine_fire)) is not None:
            claims[ROUTINE_STARTED_PRIVATE_CLAIM] = private
    if dm_facts is not None:
        claims["dm_routine"] = dm_facts
        if private_kind:
            claims[SESSION_KIND_CLAIM] = "private"
    return pyjwt.encode(claims, secret, algorithm="HS256")


def is_held_provider_row(row: McpTokenRow) -> bool:
    """A provider turn's held credential: its row carries the held label and channel."""
    return (
        row.kind == "agent"
        and row.surface == "provider_turn"
        and row.label == chat_token_label(row.jti, held=True)
    )


def provider_hold_refusal(row: McpTokenRow, claim: object) -> str | None:
    """Why a provider-turn row and a token's hold claim disagree, or None when they agree.

    Row and claim must say the same, as for a held chat token: the held label
    and channel binding with a claim naming that channel, or neither.
    """
    if not is_held_provider_row(row):
        return None if claim is None else "hold_claim_unexpected"
    if claim is None:
        return "hold_claim_missing"
    try:
        hold = parse_hold_claim(claim)
    except ValueError:
        return "hold_claim_malformed"
    if (row.platform, row.channel_id) != (hold.platform, hold.channel_id):
        return "hold_binding_mismatch"
    return None


#: A provider turn's signed leave to run host built-ins (web_fetch, memory) unattended:
#: only where `ENTRY_POINT_POLICY` allows built-ins (`turn.run`).
HOST_BUILTINS_CLAIM = "host_builtins"
#: An isolated agent's credential: of Daimon's tools the server lists and runs only those
#: that use connections, and the agent's own memory (`SessionToolset.isolated_tools`).
ISOLATED_CLAIM = "daimon_isolated"
#: The policy and run named by a provider-turn credential; no ordinary mint sets it.
CONTAINED_CLAIM = "daimon_contained"
#: An Action step's one call to Daimon's server (`workflows.tool_client`): its `execution_id`
#: is the step, it may call only that step's tool, one of Daimon's own or a read of company
#: data through `use_tool`, and it has no admin standing.
ACTION_STEP_CLAIM = "workflow_action_step"
CONTENT_FREE_CLAIM = "content_free"
#: The routine's kind when this run began, signed on its provider credential.
ROUTINE_STARTED_PRIVATE_CLAIM = "routine_started_private"

#: Mirrors `host_calls.CONFIRMED_CALL_TTL_S`; the verifier's own bound.
CONFIRMED_CALL_MAX_TTL_S = 120


def registered_agent_claims_match(
    row: McpTokenRow,
    claims: Mapping[str, object],
    *,
    now: dt.datetime,
    chat_execution: bool,
    max_ttl_s: int | None = None,
    allow_session_grant: bool = False,
    dm_facts: bool = False,
) -> bool:
    """Share the remote credential's exact mint shape with server admission.

    Vault chat credentials have their own label, issuance claim and lifetime.
    Remote chat credentials retain the mint owner's four-claim template and
    bounded registry lifetime; an arbitrary label cannot select the vault mode.
    """
    from daimon.core.turn.ceiling import (
        PINNED_CHAT_TOKEN_MAX_TTL_S,
        PROVIDER_TURN_TOKEN_MAX_TTL_S,
    )

    identity_claim = "chat_agent_id" if chat_execution else "agent_id"
    surface_cap = (
        PROVIDER_TURN_TOKEN_MAX_TTL_S
        if row.surface == "provider_turn"
        else PINNED_CHAT_TOKEN_MAX_TTL_S
    )
    max_ttl_s = surface_cap if max_ttl_s is None else min(max_ttl_s, surface_cap)
    lifetime_cap = max_ttl_s
    expiry = claims.get("exp")
    expected = {"sub", identity_claim, "jti", "exp"}
    # A provider turn's Slack DM context, as on MA's chat credential. The hold
    # claim never reaches here: both readers check it against the row first.
    if chat_execution and row.surface == "provider_turn":
        if CONTAINED_CLAIM in claims and (
            claims.get(HOST_BUILTINS_CLAIM) is True or "confirmed_call" in claims
        ):
            return False
        if isinstance(claims.get("slack_turn_context_id"), str):
            expected.add("slack_turn_context_id")
        # Its turn's seals; the identity reader refuses a malformed value.
        if SEAL_CLAIM in claims:
            expected.add(SEAL_CLAIM)
        if claims.get(HOST_BUILTINS_CLAIM) is True:
            expected.add(HOST_BUILTINS_CLAIM)
        if claims.get(ISOLATED_CLAIM) is True:
            expected.add(ISOLATED_CLAIM)
        if parse_contained_claim(claims.get(CONTAINED_CLAIM)) is not None:
            expected.add(CONTAINED_CLAIM)
        # An agent step's run and lane grant: both or neither.
        if isinstance(claims.get("workflow_run_id"), str):
            expected |= {"workflow_run_id", "execution_id"}
            if claims.get(ACTION_STEP_CLAIM) is True:
                expected.add(ACTION_STEP_CLAIM)
            # A workflow credential may carry this signed caller mark. Current
            # worker tokens omit it.
            if claims.get(CONTENT_FREE_CLAIM) is True:
                expected.add(CONTENT_FREE_CLAIM)
        # A routine's fire: both or neither, and never beside a step.
        elif isinstance(claims.get("routine_id"), str):
            expected |= {"routine_id", "execution_id"}
            # Optional while credential minters and servers deploy apart. Any present
            # value must be a bool, and no other credential kind may carry it.
            if type(claims.get(ROUTINE_STARTED_PRIVATE_CLAIM)) is bool:
                expected.add(ROUTINE_STARTED_PRIVATE_CLAIM)
            if (
                dm_facts
                and routine_fire_ids_shape(claims.get("routine_id"), claims.get("execution_id"))
                and dm_routine_facts_shape(claims.get("dm_routine"))
            ):
                expected.add("dm_routine")
                if claims.get(SESSION_KIND_CLAIM) == "private":
                    expected.add(SESSION_KIND_CLAIM)
    if allow_session_grant and chat_execution and isinstance(claims.get("chat_session_id"), str):
        expected.add("chat_session_id")
        if isinstance(claims.get("requester_account_id"), str):
            expected.add("requester_account_id")
        # A press-approved call's one-shot credential (`daimon.core.host_calls`): a
        # provider turn's only, and never longer-lived than one call.
        if isinstance(claims.get("confirmed_call"), str):
            if row.surface != "provider_turn":
                return False
            expected.add("confirmed_call")
            max_ttl_s = min(max_ttl_s, CONFIRMED_CALL_MAX_TTL_S)
            lifetime_cap = min(lifetime_cap, CONFIRMED_CALL_MAX_TTL_S)
    return (
        0 < max_ttl_s <= surface_cap
        and set(claims) == expected
        and claims["sub"] == str(row.account_id)
        and claims[identity_claim] == row.agent_id
        and claims["jti"] == str(row.jti)
        and type(expiry) is int
        and row.expires_at is not None
        and expiry == int(row.expires_at.timestamp())
        and now.timestamp() < expiry <= now.timestamp() + max_ttl_s
        and row.created_at <= now
        and (
            not chat_execution
            or 0 < (row.expires_at - row.created_at).total_seconds() <= lifetime_cap
        )
        and (
            row.surface != "provider_turn"
            or now < row.created_at + dt.timedelta(seconds=PINNED_CHAT_TOKEN_MAX_TTL_S)
            or (row.renewed_until is not None and row.renewed_until > now)
        )
    )


async def validate_agent_mcp_token(
    sessions: async_sessionmaker[AsyncSession],
    *,
    token: str,
    secret: bytes,
    scope: Scope,
    agent_id: uuid.UUID,
    now: dt.datetime,
    max_ttl_s: int | None = None,
    chat_execution: bool = False,
    surface: McpTokenSurface | None = None,
    settings: Settings | None = None,
) -> None:
    """Check a minted caller-bound token before exposing it to a remote provider.

    `surface` requires the registry row to carry exactly that surface: a
    provider turn's credential must be one the server refuses gated tools for.

    This checks the mint owner's own claims and registry facts; the MCP server
    still owns tool authorization. No provider id is substituted for the
    canonical Daimon agent identity, and a bearer never becomes a stored fact.
    Any role holds its own token, an admin acting as themselves included, as on
    a native chat turn; another account's or tenant's token is refused.
    """
    from daimon.core.features.snapshot import deployment_on
    from daimon.core.stores.accounts import get_account_with_tenant
    from daimon.core.stores.mcp_tokens import get_mcp_token

    identity_claim = "chat_agent_id" if chat_execution else "agent_id"
    try:
        claims = pyjwt.decode(
            token,
            secret,
            algorithms=["HS256"],
            options={
                "verify_exp": False,
                "verify_iat": False,
                "verify_nbf": False,
                "require": ["sub", identity_claim, "jti", "exp"],
            },
        )
        if (
            scope.is_platform
            or scope.is_legacy_host_authorized
            or claims["sub"] != scope.account_id
            or claims[identity_claim] != str(agent_id)
        ):
            raise ValueError("invalid scoped agent token")
        jti = uuid.UUID(claims["jti"])
        async with sessions() as db:
            identity = await get_account_with_tenant(db, account_id=uuid.UUID(scope.account_id))
            row = await get_mcp_token(db, jti=jti)
        if (
            identity is None
            or str(identity.tenant_id) != scope.tenant_id
            or row is None
            or row.kind != "agent"
            or row.scopes
            or str(row.account_id) != scope.account_id
            or str(row.tenant_id) != scope.tenant_id
            or row.agent_id != str(agent_id)
            or row.revoked_at is not None
            or (surface is not None and row.surface != surface)
            or provider_hold_refusal(row, claims.pop(HOLD_CLAIM, None)) is not None
            or not registered_agent_claims_match(
                row,
                claims,
                now=now,
                chat_execution=chat_execution,
                max_ttl_s=max_ttl_s,
                dm_facts=deployment_on(settings, "provider_dm_signing", row.platform or "*"),
            )
        ):
            raise ValueError("invalid scoped agent token")
    except (pyjwt.InvalidTokenError, KeyError, TypeError, ValueError):
        raise ValueError("invalid scoped agent token") from None


async def mint_operator_mcp_token(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    scopes: frozenset[OperatorScope],
    label: str | None,
    secret: bytes,
    now: dt.datetime,
    ttl_days: int,
    max_issued_usd: Decimal | None = None,
    renewal_root: uuid.UUID | None = None,
) -> str:
    """Mint a scoped operator token for one server admin's account.

    Claims are ``{sub, jti, exp, kind: "operator"}``. The scopes live only on
    the row, which the verifier reads on every request, so they can be
    narrowed or the token revoked without re-minting. The caller checks that
    the account is a server admin; the verifier re-checks it on every call.
    ``renewal_root`` is the first token's jti when this one renews a token of that family.
    """
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    jti = uuid.uuid4()
    expires_at = now + dt.timedelta(days=ttl_days)
    await create_mcp_token_row(
        session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=None,
        kind="operator",
        scopes=scopes,
        label=label,
        created_at=now,
        expires_at=expires_at,
        max_issued_usd=max_issued_usd,
        renewal_root=renewal_root,
    )
    return pyjwt.encode(
        {
            "sub": str(account_id),
            "jti": str(jti),
            "exp": int(expires_at.timestamp()),
            "kind": "operator",
        },
        secret,
        algorithm="HS256",
    )


async def mint_cli_mcp_token(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    secret: bytes,
    now: dt.datetime,
    ttl_days: int,
) -> str:
    """Mint the CLI's own token: ``{sub, iat, jti, exp, kind: "cli"}`` plus a row.

    Unlike the jti-less tokens `mint_jwt` signs, this one expires and
    `daimon mcp revoke-token` can revoke it.
    """
    return await _mint_account_mcp_token(
        session,
        account_id=account_id,
        tenant_id=tenant_id,
        secret=secret,
        now=now,
        expires_at=now + dt.timedelta(days=ttl_days),
        label=None,
    )


async def mint_panel_mcp_token(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    secret: bytes,
    now: dt.datetime,
) -> str:
    """Register a ten-minute non-admin account token for the checkout HTTP hop."""
    from daimon.core.stores.accounts import get_account_with_tenant

    identity = await get_account_with_tenant(session, account_id=account_id)
    if identity is None:
        raise ValueError("checkout requires a live account")
    return await _mint_account_mcp_token(
        session,
        account_id=account_id,
        tenant_id=identity.tenant_id,
        secret=secret,
        now=now,
        expires_at=now + dt.timedelta(minutes=10),
        label=BILLING_PANEL_TOKEN_LABEL,
    )


async def _mint_account_mcp_token(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    secret: bytes,
    now: dt.datetime,
    expires_at: dt.datetime,
    label: str | None,
) -> str:
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    jti = uuid.uuid4()
    await create_mcp_token_row(
        session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=None,
        kind="cli",
        label=label,
        created_at=now,
        expires_at=expires_at,
    )
    return pyjwt.encode(
        {
            "sub": str(account_id),
            "iat": int(now.timestamp()),
            "jti": str(jti),
            "exp": int(expires_at.timestamp()),
            "kind": "cli",
        },
        secret,
        algorithm="HS256",
    )


def coding_token_channel(
    policy: TenantAccessPolicy, *, agent: AgentRef, channel_id: str | None
) -> str | None:
    """The channel a coding-tool token minted in `channel_id` is bound to, or None.

    `channel_id` is where the panel was opened (a thread's parent channel).
    The token is bound there when the channel's readers are limited, or when
    the agent has a rule and the channel is inside it: those are the places
    where an agent key from outside every channel could not reach what the
    channel's own turns do. Anywhere else the token stays unbound. The rule
    is decided as the key's own turns will be (`build_subject` with
    ``via_agent_key``, the channel as a `build_turn_place`).
    """
    if channel_id is None:
        return None
    if effective_channel_rule(policy, channel_id).readers != "any":
        return channel_id
    ruled = bool(agent_permissions(policy, agent.names).runs_in)
    if ruled and authorize(
        policy,
        subject=build_subject(is_admin=False, platform_user_id=None, via_agent_key=True),
        action=Action.RUN_AGENT,
        surface=Surface.AGENT_CHAT,
        agent=agent,
        place=build_turn_place(channel_id=channel_id, thread_id=None),
    ):
        return channel_id
    return None


#: How long a coding key lasts: an admin's keep the 90 days they always had, an
#: owner's last 30 (the owner's standing is re-read on every request, but a
#: shorter key bounds a forgotten one).
ADMIN_CODING_KEY_TTL_DAYS = 90
OWNER_CODING_KEY_TTL_DAYS = 30


def coding_key_ttl_days(subject: Subject) -> int:
    """Days a coding key made by `subject` lasts: admins 90, owners 30."""
    return ADMIN_CODING_KEY_TTL_DAYS if subject.is_admin else OWNER_CODING_KEY_TTL_DAYS


def authorize_coding_token(
    policy: TenantAccessPolicy,
    *,
    subject: Subject,
    agent: AgentRef,
    channel_id: str | None,
    owned_by_caller: bool = False,
) -> tuple[Decision, str | None]:
    """Whether `subject` may mint a coding-tool token pressed in `channel_id`, and its binding.

    The binding is `coding_token_channel`'s; `authorize(MINT_CODING_TOKEN)`
    then decides the mint at that place. A server admin may mint the token, and
    so may the agent's owner for that agent: ``owned_by_caller`` is the live
    ownership fact the caller read (`daimon.core.agent_ownership.owns_agent`),
    never a claim from the panel's open-time snapshot.
    """
    bound_channel_id = coding_token_channel(policy, agent=agent, channel_id=channel_id)
    decision = authorize(
        policy,
        subject=subject,
        action=Action.MINT_CODING_TOKEN,
        surface=Surface.CONFIG,
        agent=agent,
        place=Place()
        if bound_channel_id is None
        else build_turn_place(channel_id=bound_channel_id, thread_id=None),
        owned_by_caller=owned_by_caller,
    )
    return decision, bound_channel_id


def token_jti(token: str) -> uuid.UUID:
    """The jti of a token this process just signed.

    Unverified on purpose: the caller minted it a statement earlier, and the
    registry row, not the signature, is the authority on revocation.
    """
    claims: dict[str, object] = pyjwt.decode(token, options={"verify_signature": False})
    raw = claims.get("jti")
    assert isinstance(raw, str), "a minted agent token always carries a jti claim"
    return uuid.UUID(raw)


def signed_contained_claim(token: str, secret: bytes) -> ContainedClaim | None:
    """The contained claim this process signed into a credential; None for any other token."""
    try:
        claims: dict[str, object] = pyjwt.decode(
            token, secret, algorithms=["HS256"], options={"verify_exp": False}
        )
    except pyjwt.PyJWTError:
        return None
    return parse_contained_claim(claims.get(CONTAINED_CLAIM))


def coding_tool_config(*, agent_name: str, public_url: str, jwt: str) -> tuple[str, str]:
    """The `claude mcp add` one-liner and the `.mcp.json` snippet for one agent token.

    The server key is `daimon-<agent-name>` so several agents share one config file.
    """
    key_name = f"daimon-{agent_name}"
    config = {key_name: {"url": public_url, "headers": {"Authorization": f"Bearer {jwt}"}}}
    cli = (
        f'claude mcp add --transport http "{key_name}" "{public_url}" '
        f'--header "Authorization: Bearer {jwt}"'
    )
    return cli, json.dumps(config, indent=2)
