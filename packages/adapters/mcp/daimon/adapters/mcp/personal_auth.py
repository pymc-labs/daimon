"""Authentication for the personal account entrance."""

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from math import isfinite
from traceback import walk_tb
from typing import Literal, cast
from uuid import UUID

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import httpx
import jwt as pyjwt
from anthropic import AnthropicError, AsyncAnthropic
from anthropic._models import construct_type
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
from daimon.core.db_transient import is_database_io_failure
from daimon.core.defaults.metadata import MA_METADATA_KEY_CONVERTED_FROM
from daimon.core.door_execution import LockedPersonalRead, Sessions
from daimon.core.evals.eval_tenant import is_eval_tenant
from daimon.core.mcp_auth import (
    PersonalKeyFacts,
    PersonalKeyUnavailable,
    confirm_personal_key_status,
    confirm_personal_read_key,
    inspect_personal_read_key,
)
from daimon.core.mcp_hold import HOLD_CLAIM
from daimon.core.mcp_identity import RequesterBodyError, read_request_body
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent, sdk_agent
from daimon.core.stores import UnflushedReadState
from daimon.core.stores.domain import McpTokenRow, Role
from daimon.core.stores.mcp_tokens import (
    get_mcp_token,
    lock_personal_cli_key,
    read_personal_cli_key,
)
from mux.contracts.errors import MuxError
from mux.drivers.anthropic import AnthropicAgents, agent_record
from pydantic import ValidationError
from sqlalchemy.exc import MultipleResultsFound, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class PersonalCliFacts:
    row: McpTokenRow
    signed_expiry: datetime
    platform_user_id: str


type AccountCredential = PersonalKeyFacts | PersonalCliFacts

type AccountRefusal = Literal[
    "invalid", "coding", "link", "membership", "suspended", "missing_tenant", "unavailable", "setup"
]


class _ConversionUnavailable(Exception):
    """The conversion record could not be checked."""


class _ClockUnavailable(Exception):
    """A clock reading or time conversion failed."""


def _operation_unavailable(error: Exception) -> bool:
    if isinstance(error, SQLAlchemyError):
        return isinstance(error, MultipleResultsFound) or is_database_io_failure(error)
    return isinstance(
        error,
        (
            _ClockUnavailable,
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            asyncpg.InternalClientError,
            OSError,
            UnflushedReadState,
            ValidationError,
            UnicodeDecodeError,
        ),
    )


def _bad_record(exc: Exception) -> bool:
    for frame, _ in walk_tb(exc.__traceback__):
        code = frame.f_code
        if code is httpx.Response.json.__code__:
            return isinstance(exc, (ValueError, RecursionError))
        if code is construct_type.__code__ and type(exc) is RuntimeError:
            return True
        if (
            code is AnthropicAgents.retrieve.__code__
            and "item" in frame.f_locals
            and isinstance(exc, AttributeError)
        ):
            return True
        if code is agent_record.__code__ and isinstance(exc, TypeError):
            return True
        if code is sdk_agent.__code__:
            return isinstance(exc, (TypeError, ValueError))
    return False


def _bad_role(exc: ValueError) -> bool:
    return type(exc) is ValueError and any(
        frame.f_code is Enum.__new__.__code__ and frame.f_locals.get("cls") is Role
        for frame, _ in walk_tb(exc.__traceback__)
    )


def _core_clock_failed(exc: Exception) -> bool:
    return any(
        frame.f_code is confirm_personal_key_status.__code__
        and "parsed" in frame.f_locals
        and "sampled_at" not in frame.f_locals
        for frame, _ in walk_tb(exc.__traceback__)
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
            scope = resource_scope(tenant_id=str(tenant_id))
            if not agent_id:
                raise _ConversionUnavailable
            try:
                agent = await retrieve_agent(client, agent_id, scope=scope, records=sessionmaker)
            except (
                MultipleResultsFound,
                AnthropicDisabled,
                AnthropicError,
                MuxError,
                httpx.HTTPError,
            ) as exc:
                raise _ConversionUnavailable from exc
            except (AttributeError, TypeError, ValueError, RuntimeError) as exc:
                if not _bad_record(exc):
                    raise
                raise _ConversionUnavailable from exc
            return _conversion_marker(getattr(agent, "metadata", object()))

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
    value = configured.get_secret_value()
    try:
        secret = value.encode("utf-8")
    except UnicodeEncodeError:
        raise PersonalKeyUnavailable from None
    if len(secret) < 32:
        raise PersonalKeyUnavailable
    pyjwt.get_algorithm_by_name("HS256").prepare_key(secret)
    try:
        OctKey.import_key(secret)  # pyright: ignore[reportUnknownMemberType]
    except ValueError:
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
    except (pyjwt.InvalidTokenError, ValueError, TypeError, RecursionError):
        return None
    try:
        claims = read_request_body(cast("bytes", decoded["payload"]))
    except RequesterBodyError:
        return None
    return cast("dict[str, object]", claims) if isinstance(claims, dict) else None


def _row_second(value: datetime) -> int:
    try:
        return int(value.timestamp())
    except (ValueError, OverflowError, RuntimeError):
        raise _ClockUnavailable from None


def _signed_expiry(seconds: int) -> datetime:
    try:
        return datetime.fromtimestamp(seconds, UTC)
    except (ValueError, OverflowError, RuntimeError):
        raise _ClockUnavailable from None


def _sample(loop: asyncio.AbstractEventLoop) -> float:
    try:
        return loop.time()
    except (ValueError, OverflowError, RuntimeError):
        raise _ClockUnavailable from None


def _cli_claims_match(claims: dict[str, object], row: McpTokenRow) -> bool:
    return (
        row.expires_at is not None
        and type(claims.get("iat")) is int
        and type(claims.get("exp")) is int
        and claims
        == {
            "sub": str(row.account_id),
            "iat": _row_second(row.created_at),
            "jti": str(row.jti),
            "exp": _row_second(row.expires_at),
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
    except ValueError as exc:
        if not _bad_role(exc):
            raise
        return "unavailable"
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
        except _ConversionUnavailable:
            return "unavailable"
        except ValueError as exc:
            if not _bad_role(exc):
                raise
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
        signed_expiry = _signed_expiry(cast("int", claims["exp"]))
        if checked_at >= signed_expiry:
            return "invalid"
        if verified.get(FOREIGN_HOME_CLAIM) is not None or is_eval_tenant(row.tenant_id):
            return "membership"
        platform_user_id = verified.get("platform_user_id")
        if not isinstance(platform_user_id, str) or not platform_user_id:
            return "link"
        return PersonalCliFacts(row, signed_expiry, platform_user_id)
    except (PersonalKeyUnavailable, pyjwt.InvalidKeyError):
        return "setup"
    except Exception as error:
        if not _operation_unavailable(error):
            raise
        return "unavailable"


async def confirm_account_credential(
    session: AsyncSession | LockedPersonalRead,
    *,
    settings: Settings,
    token: str,
    expected: AccountCredential,
) -> float | AccountRefusal:
    try:
        loop = asyncio.get_running_loop()
    except (RuntimeError, OSError):
        return "unavailable"
    try:
        if isinstance(expected, PersonalKeyFacts):
            try:
                if isinstance(session, LockedPersonalRead):
                    return await session.lock_key(settings, token, expected)
                confirmed = await confirm_personal_read_key(
                    session, settings=settings, token=token, expected=expected
                )
            except (ValueError, RuntimeError, OverflowError) as exc:
                if not _core_clock_failed(exc):
                    raise
                return "unavailable"
            if confirmed is None or confirmed.facts != expected:
                return "invalid"
            deadline = confirmed.expires_monotonic
        else:
            secret = _cli_secret(settings)
            claims = _original_claims(token, secret=secret)
            if claims is None or not _cli_claims_match(claims, expected.row):
                return "invalid"
            signed_expiry = _signed_expiry(cast("int", claims["exp"]))
            if signed_expiry != expected.signed_expiry:
                return "invalid"
            if isinstance(session, LockedPersonalRead):
                return await session.lock_cli(
                    expected.row,
                    signed_expiry,
                    expected.platform_user_id,
                )
            sampled_at = _sample(loop)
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

        now = _sample(loop)
        if not isfinite(deadline) or not isfinite(now):
            return "unavailable"
        return deadline if now < deadline else "invalid"
    except (PersonalKeyUnavailable, pyjwt.InvalidKeyError):
        return "setup"
    except Exception as error:
        if not _operation_unavailable(error):
            raise
        return "unavailable"
