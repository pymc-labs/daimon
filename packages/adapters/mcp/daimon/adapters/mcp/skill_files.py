"""`GET /skill-files/{token}`: one skill version's files as a `.tar.gz`.

Mounted on the FastMCP-derived ASGI app via `add_route`, a sibling of `/uploads/{token}`: the
signed token (`mint_skill_files_token`, minted only by `load_skill` for a skill the caller was
shown to own) IS the auth, so the route bypasses IdentityMiddleware. The agent's sandbox curls
it, so the files never pass through the model.

An unknown, expired or tampered token, and a skill that cannot be read, get the same empty 404.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import structlog
from anthropic import AsyncAnthropic
from daimon.core.skill_loading import (
    SkillUnreadable,
    fetch_skill_archive,
    verify_skill_files_token,
)
from starlette.requests import Request
from starlette.responses import Response

log = structlog.get_logger(__name__)


def build_skill_files_route(
    *, client: AsyncAnthropic, secret: str
) -> Callable[[Request], Awaitable[Response]]:
    """Build the `GET /skill-files/{token}` handler."""

    async def download(request: Request) -> Response:
        grant = verify_skill_files_token(
            secret, request.path_params["token"], now=datetime.now(UTC)
        )
        if grant is None:
            log.info("skill_files.token_unusable")
            return Response(status_code=404)
        try:
            archive = await fetch_skill_archive(client, grant)
        except SkillUnreadable:
            log.warning("skill_files.unreadable", skill_id=grant.skill_id)
            return Response(status_code=404)
        return Response(
            archive,
            media_type="application/gzip",
            headers={"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"},
        )

    return download
