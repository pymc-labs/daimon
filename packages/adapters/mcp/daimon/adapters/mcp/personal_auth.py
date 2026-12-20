"""Authentication for the personal account entrance."""

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, cast
from uuid import UUID

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import jwt as pyjwt
from daimon.adapters.mcp.auth.verifier import (
    CHAT_EXECUTION_CLAIM,
    FOREIGN_HOME_CLAIM,
    TOKEN_JTI_CLAIM,
    TOKEN_KIND_CLAIM,
    DaimonJWTVerifier,
    is_coding_key,
    would_coding_key_pass,
)
from daimon.core.admin_actions import is_personal_user_credential
from daimon.core.config import Settings
from daimon.core.door_execution import Sessions
from daimon.core.evals.eval_tenant import is_eval_tenant
from daimon.core.mcp_auth import (
    PersonalKeyFacts,
    PersonalKeyUnavailable,
    confirm_personal_read_key,
    inspect_personal_read_key,
)
from daimon.core.mcp_hold import HOLD_CLAIM
from daimon.core.mcp_identity import read_request_body
from daimon.core.stores import UnflushedReadState
from daimon.core.stores.domain import McpTokenRow
from daimon.core.stores.mcp_tokens import (
    get_mcp_token,
    lock_personal_cli_key,
    read_personal_cli_key,
)
from mux.contracts.errors import ProviderError
from pydantic import ValidationError
from sqlalchemy.exc import MultipleResultsFound, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class PersonalCliFacts:
    row: McpTokenRow
    signed_expiry: datetime


type AccountCredential = PersonalKeyFacts | PersonalCliFacts

type AccountRefusal = Literal[
    "invalid", "coding", "link", "membership", "suspended", "missing_tenant", "unavailable", "setup"
]


_OPERATION_ERRORS = (
    SQLAlchemyError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    OSError,
    UnflushedReadState,
    ValidationError,
    ProviderError,
)


def _original_claims(token: str, *, secret: bytes | None = None) -> dict[str, object] | None:
    try:
        decoded = pyjwt.PyJWS().decode_complete(
            token,
            key=secret if secret is not None else "",
            algorithms=["HS256"],
            options={"verify_signature": secret is not None},
        )
        claims = read_request_body(cast("bytes", decoded["payload"]))
    except (pyjwt.InvalidTokenError, ValueError, TypeError, RecursionError):
        return None
    return cast("dict[str, object]", claims) if isinstance(claims, dict) else None


def _cli_claims_match(claims: dict[str, object], row: McpTokenRow) -> bool:
    return (
        row.expires_at is not None
        and type(claims.get("iat")) is int
        and type(claims.get("exp")) is int
        and claims
        == {
            "sub": str(row.account_id),
            "iat": int(row.created_at.timestamp()),
            "jti": str(row.jti),
            "exp": int(row.expires_at.timestamp()),
            "kind": "cli",
        }
    )


async def _inspect_coding_key(
    session: AsyncSession, *, jti: UUID, verified: Mapping[str, object]
) -> AccountRefusal:
    row = await get_mcp_token(session, jti=jti)
    if (
        row is None
        or row.revoked_at is not None
        or (row.expires_at is not None and row.expires_at <= datetime.now(UTC))
        or row.account_id != UUID(cast("str", verified["sub"]))
        or str(row.tenant_id) != verified["tenant_id"]
        or row.agent_id != verified.get("agent_id")
        or not is_coding_key(row)
        or not await would_coding_key_pass(session, row)
    ):
        return "invalid"
    return "coding"


async def inspect_account_credential(
    sessions: Sessions,
    *,
    settings: Settings,
    verifier: DaimonJWTVerifier,
    token: str,
) -> AccountCredential | AccountRefusal:
    claims = _original_claims(token)
    if claims is None:
        return "invalid"
    try:
        if claims.get("kind") == "personal_read":
            async with sessions() as session:
                facts = await inspect_personal_read_key(session, settings=settings, token=token)
                return "invalid" if facts is None else facts

        try:
            access = await verifier.verify_token(token)
        except MultipleResultsFound:
            return "link"
        if access is None:
            return "invalid"

        verified: Mapping[str, object] = access.claims
        registered_jti = verified.get(TOKEN_JTI_CLAIM)
        if not isinstance(registered_jti, str):
            return "invalid"
        jti = UUID(registered_jti)
        async with sessions() as session:
            if verified.get(TOKEN_KIND_CLAIM) == "agent":
                return await _inspect_coding_key(session, jti=jti, verified=verified)
            reading = await read_personal_cli_key(session, jti=jti)
        if reading is None:
            return "invalid"
        row, checked_at = reading
        if (
            str(row.account_id) != verified["sub"]
            or str(row.tenant_id) != verified["tenant_id"]
            or not _cli_claims_match(claims, row)
            or not is_personal_user_credential(
                token_kind=row.kind,
                token_label=row.label,
                is_chat_execution=verified.get(CHAT_EXECUTION_CLAIM) is not False,
                execution_bindings=(
                    row.agent_id,
                    row.platform,
                    row.channel_id,
                    row.surface,
                    row.client,
                    row.eval_item_id,
                    row.renewal_root,
                    verified.get(HOLD_CLAIM),
                ),
            )
        ):
            return "invalid"
        signed_expiry = datetime.fromtimestamp(cast("int", claims["exp"]), UTC)
        if checked_at >= signed_expiry:
            return "invalid"
        if verified.get(FOREIGN_HOME_CLAIM) is not None or is_eval_tenant(row.tenant_id):
            return "membership"
        if not verified.get("platform_user_id"):
            return "link"
        return PersonalCliFacts(row=row, signed_expiry=signed_expiry)
    except PersonalKeyUnavailable:
        return "setup"
    except _OPERATION_ERRORS:
        return "unavailable"


async def confirm_account_credential(
    session: AsyncSession,
    *,
    settings: Settings,
    token: str,
    expected: AccountCredential,
) -> float | AccountRefusal:
    loop = asyncio.get_running_loop()
    try:
        if isinstance(expected, PersonalKeyFacts):
            confirmed = await confirm_personal_read_key(
                session, settings=settings, token=token, expected=expected
            )
            if confirmed is None or confirmed.facts != expected:
                return "invalid"
            deadline = confirmed.expires_monotonic
        else:
            configured_secret = settings.mcp.jwt_secret
            if configured_secret is None:
                return "setup"
            secret = configured_secret.get_secret_value().encode()
            claims = _original_claims(token, secret=secret)
            if claims is None or not _cli_claims_match(claims, expected.row):
                return "invalid"
            signed_expiry = datetime.fromtimestamp(cast("int", claims["exp"]), UTC)
            if signed_expiry != expected.signed_expiry:
                return "invalid"
            sampled_at = loop.time()
            locked = await lock_personal_cli_key(session, jti=expected.row.jti)
            if locked is None:
                return "invalid"
            row, checked_at = locked
            if row != expected.row or row.expires_at is None or checked_at >= signed_expiry:
                return "invalid"
            deadline = (
                sampled_at + (min(row.expires_at, signed_expiry) - checked_at).total_seconds()
            )
        return deadline if loop.time() < deadline else "invalid"
    except (PersonalKeyUnavailable, UnicodeError):
        return "setup"
    except _OPERATION_ERRORS:
        return "unavailable"
