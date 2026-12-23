"""JWT minting and registry checks for daimon-mcp caller credentials.

Shared primitive between `daimon.core.mcp_vault.ensure_mcp_vault` and the
CLI's `daimon mcp mint-token` command — both need to sign, neither should
cross the core/adapter boundary to reach the FastMCP verifier.

Signing functions are pure; registered mint functions use the injected session.
The injected `now` keeps lifetimes deterministic in tests. Short-lived remote
credentials are read back before provider exposure.

Server-side verification lives in `daimon.adapters.mcp.auth.verifier`
(FastMCP's `JWTVerifier`, which is authlib-backed). It owns tool authorization.

Historical internal credentials have no production minter and are rejected by
the verifier. Chat workers and CLI commands use registered mint functions.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import re
import stat
import uuid
from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Final, cast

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
from daimon.core.lead_intake_execution import WorkflowExecution, current_intake_execution
from daimon.core.mcp_hold import HOLD_CLAIM, hold_claim, parse_hold_claim
from daimon.core.mcp_identity import (
    DOOR_CLAIM,
    RECEIVER_SESSION_CLAIM,
    RELAY_CLAIM,
    SESSION_KIND_CLAIM,
    RelayBinding,
    SessionKind,
    door_claim,
    parse_door_binding,
    parse_session_receiver,
    read_request_body,
)
from daimon.core.operator_tokens import OperatorScope
from daimon.core.permissions import agent_permissions, effective_channel_rule
from daimon.core.session_seal import SEAL_CLAIM, parse_seal_claim, seal_claim
from daimon.core.stores.domain import (
    McpTokenPurpose,
    McpTokenRow,
    McpTokenSurface,
    PersonalKeyOwner,
    PersonalKeyOwnerFailure,
)
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Scope
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.door_hosted import HostedCredential
    from daimon.core.door_registration import DoorRegistration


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
    chat_session_id: str | None = None,
    session_kind: SessionKind | None = None,
    receiver_name: str | None = None,
    hold: TurnHold | None = None,
    relay: RelayBinding | None = None,
    anthropic_disabled: bool = False,
    seal_ids: Collection[str] = (),
    workflow_run_id: uuid.UUID | None = None,
    host_builtins: bool = False,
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
    if routine_id is not None and execution_id is not None:
        claims["routine_id"] = str(routine_id)
        claims["execution_id"] = str(execution_id)
    elif workflow_run_id is not None and execution_id is not None:
        claims["workflow_run_id"] = str(workflow_run_id)
        claims["execution_id"] = str(execution_id)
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


#: Registry label of a per-turn credential minted for a Gemini agent-template
#: turn. A name for people reading the registry only: what the server refuses
#: follows the row's `surface` (`provider_turn`), never its label.
NO_CONFIRMATION_LABEL = "gemini-agent-turn"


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
    #: The session's ordinary credential proved this, not the receiver's own token.
    by_session: bool = False


@dataclass(frozen=True, slots=True)
class SessionCredential:
    """A Managed Agents session's ordinary credential, once the token verifier has admitted it.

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


@dataclass(frozen=True, slots=True)
class IssuedDoorToken:
    facts: DoorTokenFacts
    token: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class PersonalKeyFacts:
    owner: PersonalKeyOwner
    jti: uuid.UUID
    created_at: dt.datetime
    expires_at: dt.datetime


@dataclass(frozen=True, slots=True)
class IssuedPersonalKey:
    facts: PersonalKeyFacts
    token: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class ConfirmedPersonalKey:
    facts: PersonalKeyFacts
    checked_at: dt.datetime
    sampled_at: float

    @property
    def expires_monotonic(self) -> float:
        return self.sampled_at + (self.facts.expires_at - self.checked_at).total_seconds()


class PersonalKeyUnavailable(Exception):
    pass


class _InvalidDoorCredential(ValueError):
    """A failed authority or registry predicate."""


_REQUIRED_DOOR_CLAIMS: Final = frozenset(
    {"sub", "chat_agent_id", "iat", "exp", "jti", "aud", RELAY_CLAIM, DOOR_CLAIM}
)
_OPTIONAL_DOOR_CLAIMS: Final = frozenset({HOLD_CLAIM, SEAL_CLAIM})


def door_token_label(jti: uuid.UUID) -> str:
    return f"{DOOR_TOKEN_LABEL_PREFIX}{jti}"


async def check_door_authority(
    session: AsyncSession, *, settings: Settings, authority: DoorAuthority
) -> None:
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.evals.eval_tenant import is_eval_tenant
    from daimon.core.stores.accounts import get_account_with_tenant

    if authority.registration not in eligible_door_registrations(settings):
        raise _InvalidDoorCredential("receiver registration is ineligible")
    declaration = next(
        door for door in settings.mcp_identity.doors if door.name == authority.registration.name
    )
    try:
        if (
            parse_door_binding(authority.relay.claim()) != authority.relay
            or authority.relay.agent_name not in declaration.agents
            or (
                authority.hold is not None
                and parse_hold_claim(hold_claim(authority.hold)) != authority.hold
            )
            or (
                authority.seal_ids
                and parse_seal_claim(seal_claim(authority.seal_ids)) != authority.seal_ids
            )
        ):
            raise ValueError
    except (TypeError, ValueError):
        raise _InvalidDoorCredential("invalid receiver restrictions") from None
    identity = await get_account_with_tenant(session, account_id=authority.account_id)
    if (
        identity is None
        or identity.tenant_id != authority.tenant_id
        or is_eval_tenant(identity.tenant_id)
        or declaration.workspaces != frozenset({f"{identity.platform}:{identity.external_id}"})
        or (authority.hold is not None and authority.hold.platform != identity.platform)
    ):
        raise _InvalidDoorCredential("receiver account does not match registration")


def _live_agent_row(
    row: McpTokenRow,
    *,
    authority: DoorAuthority | SessionCredential | HostedCredential,
    jti: uuid.UUID,
) -> bool:
    """What the registry must say about either credential.

    Split from `_door_token_facts`, whose other checks fit only the receiver's own token.
    """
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
        and (row.platform, row.channel_id)
        == ((None, None) if hold is None else (hold.platform, hold.channel_id))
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
        and row.renewal_root is None
        and row.expires_at is not None
        and expires_at <= row.expires_at
    )


def _door_token_facts(
    row: McpTokenRow | None, *, authority: DoorAuthority, jti: uuid.UUID, now: dt.datetime
) -> DoorTokenFacts:
    if (
        row is None
        or not _live_agent_row(row, authority=authority, jti=jti)
        or row.surface is not None
        or row.label != door_token_label(jti)
        or row.expires_at is None
        or row.created_at > now
        or row.created_at.microsecond != 0
        or row.expires_at.microsecond != 0
        or row.expires_at - row.created_at != CHAT_TOKEN_TTL
    ):
        raise _InvalidDoorCredential("receiver credential has no matching registry row")
    return DoorTokenFacts(authority, jti, row.expires_at)


async def read_door_token_row(
    session: AsyncSession,
    *,
    settings: Settings,
    authority: DoorAuthority,
    jti: uuid.UUID,
    now: dt.datetime,
) -> DoorTokenFacts:
    from daimon.core.stores.mcp_tokens import get_mcp_token

    await check_door_authority(session, settings=settings, authority=authority)
    row = await get_mcp_token(session, jti=jti)
    return _door_token_facts(row, authority=authority, jti=jti, now=now)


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
    """The authority a receiver token would carry, for a session's ordinary credential.

    `verify_door_mcp_token` reads it from the receiver token's own claims, which an ordinary
    credential does not have.
    """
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
    return DoorTokenFacts(authority, credential.jti, credential.expires_at, by_session=True)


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
            if facts.by_session:
                live = live_session_token_row(
                    row, authority=facts.authority, jti=facts.jti, expires_at=facts.expires_at
                )
            else:
                live = facts == _door_token_facts(
                    row, authority=facts.authority, jti=facts.jti, now=checked_at
                )
            if not live or row.renewal_root is not None or checked_at >= facts.expires_at:
                return None

            deadline = sampled_at + (facts.expires_at - checked_at).total_seconds()
            return deadline if _monotonic() < deadline else None
    except _InvalidDoorCredential:
        return None


async def mint_door_mcp_token(
    session: AsyncSession,
    *,
    settings: Settings,
    authority: DoorAuthority,
    jti: uuid.UUID,
    secret: bytes,
    now: dt.datetime,
) -> IssuedDoorToken:
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    await check_door_authority(session, settings=settings, authority=authority)
    created_at = now.astimezone(dt.UTC).replace(microsecond=0)
    expires_at = created_at + CHAT_TOKEN_TTL
    registration, hold = authority.registration, authority.hold
    claims: dict[str, object] = {
        "sub": str(authority.account_id),
        "chat_agent_id": str(authority.agent_id),
        "iat": int(created_at.timestamp()),
        "exp": int(expires_at.timestamp()),
        "jti": str(jti),
        "aud": registration.local_url,
        RELAY_CLAIM: authority.relay.claim(),
        DOOR_CLAIM: door_claim(name=registration.name, digest=registration.digest),
    }
    if hold is not None:
        claims[HOLD_CLAIM] = hold_claim(hold)
    if authority.seal_ids:
        claims[SEAL_CLAIM] = seal_claim(authority.seal_ids)
    token = pyjwt.encode(claims, secret, algorithm="HS256")
    await create_mcp_token_row(
        session,
        jti=jti,
        account_id=authority.account_id,
        tenant_id=authority.tenant_id,
        agent_id=str(authority.agent_id),
        label=door_token_label(jti),
        created_at=created_at,
        expires_at=expires_at,
        purpose="internal",
        platform=None if hold is None else hold.platform,
        channel_id=None if hold is None else hold.channel_id,
        eval_item_id=None,
    )
    return IssuedDoorToken(DoorTokenFacts(authority, jti, expires_at), token)


def _canonical_door_uuid(value: object) -> uuid.UUID:
    if isinstance(value, str):
        parsed = uuid.UUID(value)
        if str(parsed) == value:
            return parsed
    raise ValueError("invalid receiver identifier")


async def verify_door_mcp_token(
    session: AsyncSession,
    *,
    settings: Settings,
    registration: DoorRegistration,
    token: str,
    secret: bytes,
    now: dt.datetime,
) -> DoorTokenFacts | None:
    from daimon.core.stores.mcp_tokens import get_mcp_token

    if not settings.mcp_identity.doors:
        return None
    try:
        # Verify the original JWS before using the strict JSON reader. The JWT
        # decoder has already collapsed duplicate keys by the time it returns.
        signed = pyjwt.PyJWS().decode_complete(token, secret, algorithms=["HS256"])
        payload = read_request_body(cast("bytes", signed["payload"]))
        if not isinstance(payload, dict):
            return None
        claims = cast("dict[str, object]", payload)
        if (
            not _REQUIRED_DOOR_CLAIMS
            <= claims.keys()
            <= _REQUIRED_DOOR_CLAIMS | _OPTIONAL_DOOR_CLAIMS
        ):
            return None
        audience, issued, expiry = claims["aud"], claims["iat"], claims["exp"]
        if (
            type(audience) is not str
            or audience != registration.local_url
            or claims[DOOR_CLAIM] != door_claim(name=registration.name, digest=registration.digest)
            or type(issued) is not int
            or type(expiry) is not int
            or not issued <= now.timestamp() < expiry
        ):
            return None
        account_id = _canonical_door_uuid(claims["sub"])
        agent_id = _canonical_door_uuid(claims["chat_agent_id"])
        jti = _canonical_door_uuid(claims["jti"])
        relay = parse_door_binding(claims[RELAY_CLAIM])
        hold = parse_hold_claim(claims[HOLD_CLAIM]) if HOLD_CLAIM in claims else None
        if hold is not None and hold_claim(hold) != claims[HOLD_CLAIM]:
            return None
        seals: frozenset[str] = frozenset()
        if SEAL_CLAIM in claims:
            parsed = parse_seal_claim(claims[SEAL_CLAIM])
            if not parsed or seal_claim(parsed) != claims[SEAL_CLAIM]:
                return None
            seals = parsed
    except (pyjwt.InvalidTokenError, ValueError, TypeError, RecursionError):
        return None

    row = await get_mcp_token(session, jti=jti)
    if row is None or issued != int(row.created_at.timestamp()):
        return None
    authority = DoorAuthority(registration, row.tenant_id, account_id, agent_id, relay, hold, seals)
    try:
        await check_door_authority(session, settings=settings, authority=authority)
        facts = _door_token_facts(row, authority=authority, jti=jti, now=now)
    except _InvalidDoorCredential:
        return None
    return facts if expiry == int(facts.expires_at.timestamp()) else None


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
    hold: TurnHold | None = None,
    relay: RelayBinding | None = None,
    ttl: dt.timedelta = CHAT_TOKEN_TTL,
    anthropic_disabled: bool = False,
    seal_ids: Collection[str] = (),
    eval_item_id: uuid.UUID | None = None,
    host_builtins: bool = False,
    workflow_execution: WorkflowExecution | None = None,
) -> tuple[str, uuid.UUID, dt.datetime]:
    """Register one expiring ordinary-chat credential with the existing token owner.

    An agent-kind row binds the executing agent, but the JWT deliberately uses
    chat_agent_id rather than the restricted external agent-chat agent_id claim.
    Old tokens remain independently revocable until their bounded expiry; rotating
    a shared vault does not revoke credentials of an already-running turn.
    Self-hosted callers sign the Anthropic prohibition into the credential so it
    remains enforceable even if the underlying agent record is later removed.
    They also sign ``host_builtins`` and an agent step's ``workflow_execution``, as
    `mint_agent_mcp_token` does for a provider turn.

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
    execution = workflow_execution or (
        (routine_execution or current_intake_execution.get()) if chat_session_id else None
    )
    run = isinstance(execution, WorkflowExecution)
    token = mint_jwt(
        routine_id=execution[0] if execution and not run else None,
        workflow_run_id=execution[0] if execution and run else None,
        execution_id=execution[1] if execution else None,
        account_id=account_id,
        chat_agent_id=agent_id,
        anthropic_disabled=anthropic_disabled,
        host_builtins=host_builtins,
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
) -> str:
    """Mint a long-lived, revocable, agent-scoped MCP JWT.

    Writes an mcp_tokens row (jti registry) then signs a token carrying
    exactly {sub, agent_id, jti, exp} — no role, no tenant_id. Explicit
    ``chat_execution`` instead signs ``chat_agent_id`` and requires a TTL of
    at most 900 seconds, retaining the ordinary source chat tool surface.
    Existing external agent credentials retain ``agent_id`` and their narrower
    surface; callers must validate the expected mode before provider exposure.
    The verifier re-derives role and tenant from the DB on each request.

    `agent_id` is the derived per-agent UUID (derive_agent_uuid output).
    It is stringified into both the row column and the `agent_id` claim.

    `now` and `secret` are injected per guideline:architecture — no globals,
    no datetime.now() inside core logic.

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
    ``action_step`` marks its execution as an Action step's own-tool call
    (`ACTION_STEP_CLAIM`). Nothing else may carry any of them.
    """
    # Registered chat execution retains the ordinary chat surface. External
    # agent keys keep their existing restricted agent-chat surface. The signed
    # identity claim selects the mode; both modes use the same registry owner.
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    if chat_execution and not 0 < ttl_days * 86400 <= 900:
        raise ValueError("registered chat execution requires a TTL of at most 900 seconds")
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
        or workflow_execution is not None
    ) and surface != "provider_turn":
        raise ValueError("only a provider-turn credential carries turn flags")
    jti = jti or uuid.uuid4()
    if hold is not None:
        if platform is not None:
            raise ValueError("a held credential is bound to its hold's channel")
        label, platform, channel_id = (
            chat_token_label(jti, held=True),
            hold.platform,
            hold.channel_id,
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
    if workflow_execution is not None:
        claims["workflow_run_id"] = str(workflow_execution.run_id)
        claims["execution_id"] = str(workflow_execution.execution_id)
        if action_step:
            claims[ACTION_STEP_CLAIM] = True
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
#: An Action step's own-tool call (`workflows.tool_client`): its `execution_id` is the step,
#: it may call only that step's tool, and it has no admin standing.
ACTION_STEP_CLAIM = "workflow_action_step"

#: Mirrors `host_calls.CONFIRMED_CALL_TTL_S`; the verifier's own bound.
CONFIRMED_CALL_MAX_TTL_S = 120


def registered_agent_claims_match(
    row: McpTokenRow,
    claims: Mapping[str, object],
    *,
    now: dt.datetime,
    chat_execution: bool,
    max_ttl_s: int = 900,
    allow_session_grant: bool = False,
) -> bool:
    """Share the remote credential's exact mint shape with server admission.

    Vault chat credentials have their own label, issuance claim and lifetime.
    Remote chat credentials retain the mint owner's four-claim template and
    bounded registry lifetime; an arbitrary label cannot select the vault mode.
    """
    identity_claim = "chat_agent_id" if chat_execution else "agent_id"
    expiry = claims.get("exp")
    expected = {"sub", identity_claim, "jti", "exp"}
    # A provider turn's Slack DM context, as on MA's chat credential. The hold
    # claim never reaches here: both readers check it against the row first.
    if chat_execution and row.surface == "provider_turn":
        if isinstance(claims.get("slack_turn_context_id"), str):
            expected.add("slack_turn_context_id")
        # Its turn's seals; the identity reader refuses a malformed value.
        if SEAL_CLAIM in claims:
            expected.add(SEAL_CLAIM)
        if claims.get(HOST_BUILTINS_CLAIM) is True:
            expected.add(HOST_BUILTINS_CLAIM)
        # An agent step's run and lane grant: both or neither.
        if isinstance(claims.get("workflow_run_id"), str):
            expected |= {"workflow_run_id", "execution_id"}
            if claims.get(ACTION_STEP_CLAIM) is True:
                expected.add(ACTION_STEP_CLAIM)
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
    return (
        0 < max_ttl_s <= 900
        and set(claims) == expected
        and claims["sub"] == str(row.account_id)
        and claims[identity_claim] == row.agent_id
        and claims["jti"] == str(row.jti)
        and type(expiry) is int
        and row.expires_at is not None
        and expiry == int(row.expires_at.timestamp())
        and now.timestamp() < expiry <= now.timestamp() + max_ttl_s
        and row.created_at <= now
        and (not chat_execution or 0 < (row.expires_at - row.created_at).total_seconds() <= 900)
    )


async def validate_agent_mcp_token(
    sessions: async_sessionmaker[AsyncSession],
    *,
    token: str,
    secret: bytes,
    scope: Scope,
    agent_id: uuid.UUID,
    now: dt.datetime,
    max_ttl_s: int = 900,
    chat_execution: bool = False,
    surface: McpTokenSurface | None = None,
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
                row, claims, now=now, chat_execution=chat_execution, max_ttl_s=max_ttl_s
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


_PERSONAL_KEY_CLAIMS = frozenset({"sub", "jti", "iat", "exp", "kind", "aud"})
_UUID_TEXT = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
_PERSONAL_SUBJECT = re.compile(
    rf"urn:daimon:personal:{_UUID_TEXT}:{_UUID_TEXT}:{_UUID_TEXT}:[1-9][0-9]*"
)


def personal_key_configuration(settings: Settings) -> tuple[bytes, str]:
    configured_secret = settings.mcp.jwt_secret
    public_url = settings.mcp.public_url
    root = settings.mcp.app_root_url
    if configured_secret is None or public_url is None or not root:
        raise PersonalKeyUnavailable
    if any(
        part is not None
        for part in (
            public_url.username,
            public_url.password,
            public_url.query,
            public_url.fragment,
        )
    ):
        raise PersonalKeyUnavailable
    try:
        secret = configured_secret.get_secret_value().encode("utf-8")
    except UnicodeError:
        raise PersonalKeyUnavailable from None
    if len(secret) < 32:
        raise PersonalKeyUnavailable
    return secret, root


def _personal_key_payload(facts: PersonalKeyFacts, root: str) -> dict[str, str | int]:
    owner = facts.owner
    return {
        "sub": (
            f"urn:daimon:personal:{owner.account_id}:"
            f"{owner.person_id}:{owner.principal_id}:{owner.platform_user_id}"
        ),
        "jti": str(facts.jti),
        "iat": int(facts.created_at.timestamp()),
        "exp": int(facts.expires_at.timestamp()),
        "kind": "personal_read",
        "aud": f"{root}/personal/{owner.platform}/mcp-identity/{owner.workspace_id}",
    }


async def mint_personal_read_key(
    session: AsyncSession,
    *,
    settings: Settings,
    owner: PersonalKeyOwner,
) -> IssuedPersonalKey:
    from daimon.core.stores.identity import valid_personal_key_owner
    from daimon.core.stores.mcp_tokens import create_mcp_token_row, personal_key_time

    secret, root = personal_key_configuration(settings)
    if not valid_personal_key_owner(owner):
        raise ValueError("invalid personal key owner")
    created_at = await personal_key_time(session)
    facts = PersonalKeyFacts(
        owner=owner,
        jti=uuid.uuid4(),
        created_at=created_at,
        expires_at=created_at + dt.timedelta(days=OWNER_CODING_KEY_TTL_DAYS),
    )
    await create_mcp_token_row(
        session,
        jti=facts.jti,
        account_id=owner.account_id,
        tenant_id=owner.tenant_id,
        agent_id=None,
        label="company-data-read",
        kind="cli",
        purpose="internal",
        scopes=(),
        created_at=facts.created_at,
        expires_at=facts.expires_at,
    )
    token = pyjwt.encode(_personal_key_payload(facts, root), secret, algorithm="HS256")
    return IssuedPersonalKey(facts, token)


def _personal_key_claims(token: str, secret: bytes) -> tuple[uuid.UUID, dict[str, object]] | None:
    try:
        signed = pyjwt.PyJWS().decode_complete(token, secret, algorithms=["HS256"])
        payload = read_request_body(cast("bytes", signed["payload"]))
        if not isinstance(payload, dict):
            return None
        claims = cast("dict[str, object]", payload)
        if claims.keys() != _PERSONAL_KEY_CLAIMS:
            return None
        sub, jti, kind, audience = claims["sub"], claims["jti"], claims["kind"], claims["aud"]
        issued, expiry = claims["iat"], claims["exp"]
        if (
            type(sub) is not str
            or _PERSONAL_SUBJECT.fullmatch(sub) is None
            or type(jti) is not str
            or type(kind) is not str
            or kind != "personal_read"
            or type(audience) is not str
            or type(issued) is not int
            or type(expiry) is not int
            or expiry - issued != 2_592_000
        ):
            return None
        parsed = uuid.UUID(jti)
        return (parsed, claims) if str(parsed) == jti else None
    except (pyjwt.InvalidTokenError, ValueError, TypeError, RecursionError):
        return None


async def _personal_key_facts(
    session: AsyncSession,
    *,
    row: McpTokenRow,
    claims: dict[str, object],
    root: str,
) -> PersonalKeyFacts | PersonalKeyOwnerFailure | None:
    from daimon.core.ma_identity import derive_tenant_uuid
    from daimon.core.stores.identity import read_personal_key_identity

    if row.expires_at is None or (
        claims["iat"] != int(row.created_at.timestamp())
        or claims["exp"] != int(row.expires_at.timestamp())
    ):
        return None
    subject = cast("str", claims["sub"])
    account_subject = f"urn:daimon:personal:{row.account_id}:"
    audience_prefix = f"{root}/personal/discord/mcp-identity/"
    audience = cast("str", claims["aud"])
    workspace_id = audience.removeprefix(audience_prefix)
    if (
        not subject.startswith(account_subject)
        or workspace_id == audience
        or re.fullmatch(r"[1-9][0-9]*", workspace_id) is None
        or derive_tenant_uuid(platform="discord", workspace_id=workspace_id) != row.tenant_id
    ):
        return None
    owner, identities = await read_personal_key_identity(
        session,
        tenant_id=row.tenant_id,
        account_id=row.account_id,
    )
    if isinstance(owner, PersonalKeyOwner):
        facts = PersonalKeyFacts(owner, row.jti, row.created_at, row.expires_at)
        return facts if _personal_key_payload(facts, root) == claims else None

    if identities:
        identity = identities[0]
        if identity.platform != "discord" or identity.workspace_id != workspace_id:
            return None
        if identity.person_id is not None:
            person_subject = f"{account_subject}{identity.person_id}:"
            if not subject.startswith(person_subject):
                return None
            candidates = [
                candidate for candidate in identities if candidate.principal_id is not None
            ]
            if candidates and not any(
                subject == f"{person_subject}{candidate.principal_id}:{candidate.platform_user_id}"
                for candidate in candidates
            ):
                return None
    return owner


async def inspect_personal_read_key(
    session: AsyncSession,
    *,
    settings: Settings,
    token: str,
) -> PersonalKeyFacts | PersonalKeyOwnerFailure | None:
    from daimon.core.stores.mcp_tokens import read_personal_key

    secret, root = personal_key_configuration(settings)
    parsed = _personal_key_claims(token, secret)
    if parsed is None:
        return None
    jti, claims = parsed
    try:
        row = await read_personal_key(session, jti=jti)
        if row is not None:
            return await _personal_key_facts(session, row=row, claims=claims, root=root)
    except ValidationError:
        return None
    return None


async def verify_personal_read_key(
    session: AsyncSession,
    *,
    settings: Settings,
    token: str,
) -> PersonalKeyFacts | None:
    facts = await inspect_personal_read_key(session, settings=settings, token=token)
    return facts if isinstance(facts, PersonalKeyFacts) else None


async def confirm_personal_read_key(
    session: AsyncSession,
    *,
    settings: Settings,
    token: str,
    expected: PersonalKeyFacts,
) -> ConfirmedPersonalKey | None:
    result = await confirm_personal_key_status(
        session,
        settings=settings,
        token=token,
        expected=expected,
    )
    return result if isinstance(result, ConfirmedPersonalKey) else None


async def confirm_personal_key_status(
    session: AsyncSession,
    *,
    settings: Settings,
    token: str,
    expected: PersonalKeyFacts,
) -> ConfirmedPersonalKey | PersonalKeyOwnerFailure | None:
    """Keep authenticated owner failures separate from invalid key material."""
    from daimon.core.stores.mcp_tokens import lock_personal_key

    secret, root = personal_key_configuration(settings)
    parsed = _personal_key_claims(token, secret)
    if parsed is None or parsed[0] != expected.jti:
        return None
    try:
        loop = asyncio.get_running_loop()
        sampled_at = loop.time()
        locked = await lock_personal_key(session, jti=expected.jti)
        if locked is None:
            return None
        row, checked_at = locked
        facts = await _personal_key_facts(session, row=row, claims=parsed[1], root=root)
    except ValidationError:
        return None
    if isinstance(facts, str):
        return facts
    if facts != expected:
        return None
    return ConfirmedPersonalKey(facts=expected, checked_at=checked_at, sampled_at=sampled_at)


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
