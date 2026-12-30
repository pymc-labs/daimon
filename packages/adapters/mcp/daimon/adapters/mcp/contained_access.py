"""One live containment check for direct tools and relayed connector calls."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.core.config import Settings
from daimon.core.contained_run import (
    ContainedGrant,
    admits,
    authority,
    ceiling_now,
    contained_tool_policy,
    parse_contained_claim,
    verified_grant,
)
from daimon.core.mcp_auth import CONTAINED_CLAIM
from daimon.core.stores.mcp_tokens import get_mcp_token
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _check(
    session: AsyncSession,
    settings: Settings,
    grant: ContainedGrant,
    *,
    server: str,
    tool: str | None,
    session_id: str | None,
) -> bool:
    binding = grant.binding
    if binding is None or not await authority(session, settings, binding, session_id=session_id):
        return False
    if tool is not None:
        return await admits(session, settings, grant, server, tool)
    for name in contained_tool_policy(grant).get(server, ()):
        if await admits(session, settings, grant, server, name):
            return True
    return False


async def admits_identity(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    identity: AuthIdentity,
    *,
    server: str,
    tool: str | None,
) -> bool:
    """Use the grant the token verifier placed on the caller's identity."""
    if identity.contained_claim is None:
        return True
    grant = identity.contained_grant
    if grant is None or grant.binding is None:
        return False
    try:
        async with sessions() as session:
            return await _check(
                session,
                settings,
                grant,
                server=server,
                tool=tool,
                session_id=identity.chat_session_id,
            )
    except SQLAlchemyError:
        return False


async def admits_claims(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    claims: Mapping[str, object],
    *,
    server: str,
    tool: str | None,
) -> bool:
    """Reload the credential row for a nested call that carries only claims."""
    if CONTAINED_CLAIM not in claims:
        return True
    claim = parse_contained_claim(claims.get(CONTAINED_CLAIM))
    jti = claims.get("jti")
    if claim is None or not isinstance(jti, str):
        return False
    try:
        token_id = uuid.UUID(jti)
    except ValueError:
        return False
    try:
        async with sessions() as session:
            row = await get_mcp_token(session, jti=token_id)
            if (
                row is None
                or row.revoked_at is not None
                or (row.expires_at is not None and row.expires_at <= datetime.now(UTC))
            ):
                return False
            grant = verified_grant(claim, row)
            if grant is None:
                return False
            raw_session = claims.get("chat_session_id")
            return await _check(
                session,
                settings,
                grant,
                server=server,
                tool=tool,
                session_id=raw_session if isinstance(raw_session, str) else None,
            )
    except SQLAlchemyError:
        return False


async def admits_skill_identity(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    identity: AuthIdentity,
    *,
    skill_id: str,
    version: str,
) -> bool:
    """A load needs both its frozen pin and a pin still held at the run's place."""
    if identity.contained_claim is None:
        return True
    grant = identity.contained_grant
    pin = (skill_id, version)
    if grant is None or grant.binding is None or pin not in grant.skills:
        return False
    try:
        async with sessions() as session:
            if not await authority(
                session, settings, grant.binding, session_id=identity.chat_session_id
            ):
                return False
            current = await ceiling_now(session, settings, grant)
            return current is not None and pin in current.skills
    except SQLAlchemyError:
        return False


__all__ = ["admits_claims", "admits_identity", "admits_skill_identity"]
