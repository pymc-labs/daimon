"""`GET /skill-files/{token}`: one skill version's files as a `.tar.gz`.

Mounted on the FastMCP-derived ASGI app via `add_route`, a sibling of `/uploads/{token}`: the
signed token (`mint_skill_files_token`, minted only by `load_skill` for a skill the caller was
shown to own) IS the auth, so the route bypasses IdentityMiddleware. The agent's sandbox curls
it, so the files never pass through the model.

An unknown, expired or tampered token, and a skill that cannot be read, get the same empty 404.
A skill past its hourly limit, or one that waited `_WAIT_S` for its turn to build, gets a 429.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import structlog
from anthropic import AsyncAnthropic
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.skill_loading import (
    SkillUnreadable,
    fetch_skill_archive,
    verify_skill_files_token,
)
from starlette.requests import Request
from starlette.responses import Response

log = structlog.get_logger(__name__)

_BUILDING_AT_ONCE = 4  # each archive is built in memory, up to 28 MiB
_WAIT_S = 20.0  # how long a download waits for its turn to build


def build_skill_files_route(
    *, client: AsyncAnthropic, secret: str, rate_limiter: RateLimiter, wait_s: float = _WAIT_S
) -> Callable[[Request], Awaitable[Response]]:
    """Build the `GET /skill-files/{token}` handler."""

    building = asyncio.Semaphore(_BUILDING_AT_ONCE)

    async def download(request: Request) -> Response:
        grant = verify_skill_files_token(
            secret, request.path_params["token"], now=datetime.now(UTC)
        )
        if grant is None:
            log.info("skill_files.token_unusable")
            return Response(status_code=404)
        key = f"{grant.scope.tenant_id}:{grant.skill_id}"
        refused = Response(status_code=429, headers={"Retry-After": "60"})
        if not rate_limiter.check_and_record(key):
            log.warning("skill_files.over_limit", skill_id=grant.skill_id)
            return refused
        try:
            await asyncio.wait_for(building.acquire(), wait_s)
        except TimeoutError:
            log.warning("skill_files.busy", skill_id=grant.skill_id)
            return refused
        try:
            archive = await fetch_skill_archive(client, grant)
        except SkillUnreadable:
            log.warning("skill_files.unreadable", skill_id=grant.skill_id)
            return Response(status_code=404)
        finally:
            building.release()
        return Response(
            archive,
            media_type="application/gzip",
            headers={"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"},
        )

    return download
