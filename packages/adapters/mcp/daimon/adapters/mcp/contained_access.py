"""One live containment check for direct tools and relayed connector calls."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.core.config import Settings
from daimon.core.contained_run import (
    ContainedGrant,
    authority,
    ceiling_now,
    contained_tool_policy,
    parse_contained_claim,
    verified_grant,
)
from daimon.core.mcp_auth import CONTAINED_CLAIM
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _visible(
    session: AsyncSession,
    settings: Settings,
    grant: ContainedGrant,
    *,
    session_id: str | None,
) -> tuple[dict[str, frozenset[str]], frozenset[tuple[str, str]]]:
    """One authority and one live ceiling read for a whole listing or call."""
    binding = grant.binding
    if binding is None or not await authority(session, settings, binding, session_id=session_id):
        return {}, frozenset()
    current = await ceiling_now(session, settings, grant)
    if current is None:
        return {}, frozenset()
    live = {DAIMON_SERVER_NAME: current.daimon_tools, **dict(current.connector_reads)}
    frozen = {key: frozenset(names) for key, names in contained_tool_policy(grant).items()}
    return (
        {key: names & live.get(key, frozenset()) for key, names in frozen.items()},
        frozenset(grant.skills) & frozenset(current.skills),
    )


async def visible_identity(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    identity: AuthIdentity,
    *,
    server: str,
) -> frozenset[str] | None:
    """None means unrestricted; an empty set means a contained run sees nothing."""
    if identity.contained_claim is None:
        return None
    grant = identity.contained_grant
    if grant is None or grant.binding is None:
        return frozenset()
    try:
        async with sessions() as session:
            tools, _ = await _visible(session, settings, grant, session_id=identity.chat_session_id)
            return tools.get(server, frozenset())
    except SQLAlchemyError:
        return frozenset()


async def visible_skills_identity(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    identity: AuthIdentity,
) -> frozenset[tuple[str, str]] | None:
    if identity.contained_claim is None:
        return None
    grant = identity.contained_grant
    if grant is None or grant.binding is None:
        return frozenset()
    try:
        async with sessions() as session:
            _, skills = await _visible(
                session, settings, grant, session_id=identity.chat_session_id
            )
            return skills
    except SQLAlchemyError:
        return frozenset()


async def admits_identity(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    identity: AuthIdentity,
    *,
    server: str,
    tool: str | None,
) -> bool:
    """Use the grant the token verifier placed on the caller's identity."""
    visible = await visible_identity(sessions, settings, identity, server=server)
    return visible is None or (tool in visible if tool is not None else bool(visible))


async def admits_claims(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    claims: Mapping[str, object],
    *,
    server: str,
    tool: str | None,
) -> bool:
    """Reload the credential row for a nested call that carries only claims."""
    visible = await visible_claims(sessions, settings, claims, server=server)
    return visible is None or (tool in visible if tool is not None else bool(visible))


async def visible_claims(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    claims: Mapping[str, object],
    *,
    server: str,
) -> frozenset[str] | None:
    """Reload one credential row and read the complete visible server toolset once."""
    if CONTAINED_CLAIM not in claims:
        return None
    claim = parse_contained_claim(claims.get(CONTAINED_CLAIM))
    jti = claims.get("jti")
    if claim is None or not isinstance(jti, str):
        return frozenset()
    try:
        token_id = uuid.UUID(jti)
    except ValueError:
        return frozenset()
    try:
        async with sessions() as session:
            row = await get_mcp_token(session, jti=token_id)
            if (
                row is None
                or row.revoked_at is not None
                or (row.expires_at is not None and row.expires_at <= datetime.now(UTC))
            ):
                return frozenset()
            grant = verified_grant(claim, row)
            if grant is None:
                return frozenset()
            raw_session = claims.get("chat_session_id")
            visible, _ = await _visible(
                session,
                settings,
                grant,
                session_id=raw_session if isinstance(raw_session, str) else None,
            )
            return visible.get(server, frozenset())
    except SQLAlchemyError:
        return frozenset()


async def admits_skill_identity(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    identity: AuthIdentity,
    *,
    skill_id: str,
    version: str,
) -> bool:
    """A load needs both its frozen pin and a pin still held at the run's place."""
    visible = await visible_skills_identity(sessions, settings, identity)
    return visible is None or (skill_id, version) in visible


__all__ = [
    "admits_claims",
    "admits_identity",
    "admits_skill_identity",
    "visible_identity",
    "visible_claims",
    "visible_skills_identity",
]
