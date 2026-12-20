"""Authentication for the personal account entrance."""

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from math import isfinite
from typing import Literal, cast
from uuid import UUID

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import httpx
import jwt as pyjwt
from anthropic import AnthropicError, AsyncAnthropic
from authlib.jose import OctKey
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
from daimon.core.anthropic_guard import AnthropicDisabled
from daimon.core.config import Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_CONVERTED_FROM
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
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores import UnflushedReadState
from daimon.core.stores.domain import McpTokenRow
from daimon.core.stores.mcp_tokens import (
    get_mcp_token,
    lock_personal_cli_key,
    read_personal_cli_key,
)
from mux.contracts.errors import MuxError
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


class _ConversionUnavailable(Exception):
    """The conversion record could not be checked."""


_OPERATION_ERRORS = (
    SQLAlchemyError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,
    OSError,
    UnflushedReadState,
    ValidationError,
    UnicodeError,
    MuxError,
    AnthropicDisabled,
    AnthropicError,
    httpx.HTTPError,
    _ConversionUnavailable,
)


def _conversion_marker(metadata: object) -> str | None:
    if metadata is None:
        return None
    if not isinstance(metadata, Mapping):
        raise _ConversionUnavailable
    values = cast("Mapping[str, object]", metadata)
    if MA_METADATA_KEY_CONVERTED_FROM not in values:
        return None
    marker = values[MA_METADATA_KEY_CONVERTED_FROM]
    if not isinstance(marker, str):
        raise _ConversionUnavailable
    return marker


class PersonalAccountVerifier(DaimonJWTVerifier):
    """Use ordinary verification with an observable conversion lookup."""

    def __init__(
        self,
        *,
        secret: bytes,
        sessionmaker: Sessions,
        client: AsyncAnthropic | None,
        legacy_token_cutoff: datetime | None = None,
        allow_legacy_tokens: bool = False,
    ) -> None:
        async def converted_from(tenant_id: UUID, agent_id: str) -> str | None:
            try:
                agent = await retrieve_agent(
                    client,
                    agent_id,
                    scope=resource_scope(tenant_id=str(tenant_id)),
                    records=sessionmaker,
                )
                return _conversion_marker(agent.metadata)
            except (
                AnthropicDisabled,
                AnthropicError,
                MuxError,
                httpx.HTTPError,
                SQLAlchemyError,
                asyncpg.PostgresError,
                asyncpg.InterfaceError,
                asyncpg.InternalClientError,
                UnflushedReadState,
                OSError,
                ValueError,
                TypeError,
                AttributeError,
                LookupError,
                RuntimeError,
                OverflowError,
            ) as exc:
                raise _ConversionUnavailable from exc

        super().__init__(
            secret=secret,
            sessionmaker=sessionmaker,
            legacy_token_cutoff=legacy_token_cutoff,
            allow_legacy_tokens=allow_legacy_tokens,
            converted_from=converted_from,
        )


def _cli_secret(settings: Settings) -> bytes:
    configured = settings.mcp.jwt_secret
    if configured is None:
        raise PersonalKeyUnavailable
    try:
        secret = configured.get_secret_value().encode("utf-8")
    except UnicodeError:
        raise PersonalKeyUnavailable from None
    if len(secret) < 32:
        raise PersonalKeyUnavailable
    try:
        pyjwt.get_algorithm_by_name("HS256").prepare_key(secret)
        OctKey.import_key(secret)
    except (pyjwt.InvalidKeyError, ValueError):
        raise PersonalKeyUnavailable from None
    if secret.startswith(b"{") and secret.endswith(b"}"):
        raise PersonalKeyUnavailable
    return secret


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
    ):
        return "invalid"
    try:
        standing = await would_coding_key_pass(session, row)
    except MultipleResultsFound:
        return "link"
    return "coding" if standing else "invalid"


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

        secret = _cli_secret(settings)
        if not isinstance(
            verifier, PersonalAccountVerifier
        ) or verifier.public_key != secret.decode("utf-8"):
            return "setup"

        expiry = claims.get("exp")
        if isinstance(expiry, float) and not isfinite(expiry):
            return "invalid"

        try:
            access = await verifier.verify_token(token)
        except MultipleResultsFound:
            return "link"
        except (ValueError, RuntimeError, OverflowError):
            return "unavailable"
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
    except (PersonalKeyUnavailable, pyjwt.InvalidKeyError):
        return "setup"
    except _OPERATION_ERRORS:
        return "unavailable"
    except (ValueError, RuntimeError, OverflowError):
        return "unavailable"


async def confirm_account_credential(
    session: AsyncSession,
    *,
    settings: Settings,
    token: str,
    expected: AccountCredential,
) -> float | AccountRefusal:
    try:
        loop = asyncio.get_running_loop()
        if isinstance(expected, PersonalKeyFacts):
            confirmed = await confirm_personal_read_key(
                session, settings=settings, token=token, expected=expected
            )
            if confirmed is None or confirmed.facts != expected:
                return "invalid"
            deadline = confirmed.expires_monotonic
        else:
            secret = _cli_secret(settings)
            claims = _original_claims(token, secret=secret)
            if claims is None or not _cli_claims_match(claims, expected.row):
                return "invalid"
            signed_expiry = datetime.fromtimestamp(cast("int", claims["exp"]), UTC)
            if signed_expiry != expected.signed_expiry:
                return "invalid"
            sampled_at = loop.time()
            if not isfinite(sampled_at):
                return "unavailable"
            locked = await lock_personal_cli_key(session, jti=expected.row.jti)
            if locked is None:
                return "invalid"
            row, checked_at = locked
            if row != expected.row or row.expires_at is None or checked_at >= signed_expiry:
                return "invalid"
            deadline = (
                sampled_at + (min(row.expires_at, signed_expiry) - checked_at).total_seconds()
            )

        now = loop.time()
        if not isfinite(deadline) or not isfinite(now):
            return "unavailable"
        return deadline if now < deadline else "invalid"
    except (PersonalKeyUnavailable, pyjwt.InvalidKeyError):
        return "setup"
    except _OPERATION_ERRORS:
        return "unavailable"
    except (ValueError, RuntimeError, OverflowError):
        return "unavailable"
