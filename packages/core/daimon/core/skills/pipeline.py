"""End-to-end skill sync pipeline: fetch repo -> discover -> sync to MA or the catalog."""

from __future__ import annotations

import shutil
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, nullcontext

import httpx
import structlog
from anthropic import AsyncAnthropic
from daimon.core.defaults.report import ResourceOutcome
from daimon.core.errors import DaimonError
from daimon.core.skills.discover import DiscoveredSkill, discover_skills
from daimon.core.skills.fetch import fetch_repo
from daimon.core.skills.sync import sync_skills
from daimon.core.skills.write_lock import skill_write_lock
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


@asynccontextmanager
async def fetched_skills(
    http_client: httpx.AsyncClient,
    *,
    url: str,
    branch: str = "main",
    path: str = "",
    token: str | None = None,
    max_tarball_bytes: int = 50 * 1024 * 1024,
    max_tarball_decompressed_bytes: int = 200 * 1024 * 1024,
) -> AsyncIterator[list[DiscoveredSkill]]:
    """The skills found in `path` of a repository's branch; the files stay until the block ends.

    Raises:
        DaimonError: If ``path`` escapes the repo root or does not exist.
    """
    result = await fetch_repo(
        http_client,
        url,
        branch=branch,
        token=token,
        max_tarball_bytes=max_tarball_bytes,
        max_tarball_decompressed_bytes=max_tarball_decompressed_bytes,
    )
    try:
        discover_root = result.path / path if path else result.path
        if path:
            try:
                discover_root.resolve().relative_to(result.path.resolve())
            except ValueError as exc:
                raise DaimonError(f"path {path!r} escapes the repository root") from exc
            if not discover_root.exists():
                raise DaimonError(f"path {path!r} not found in fetched repository")
        yield discover_skills(discover_root)
    finally:
        shutil.rmtree(result.cleanup_dir, ignore_errors=True)


async def run_skill_sync(
    client: AsyncAnthropic,
    http_client: httpx.AsyncClient,
    *,
    url: str,
    branch: str = "main",
    path: str = "",
    tenant_id: uuid.UUID,
    seeded_skill_names: frozenset[str],
    is_admin: bool,
    token: str | None = None,
    max_tarball_bytes: int = 50 * 1024 * 1024,
    max_tarball_decompressed_bytes: int = 200 * 1024 * 1024,
    sessions: async_sessionmaker[AsyncSession],
    verify: Callable[[list[DiscoveredSkill]], Awaitable[None]] | None = None,
    preview: bool = False,
) -> list[ResourceOutcome]:
    """Fetch a GitHub repo, discover SKILL.md files, and sync them to MA.

        The full pipeline: ``fetch_repo`` -> path scoping + validation ->
        ``discover_skills`` -> ``sync_skills``. Temp directory is cleaned up
        in a ``finally`` block even on error.

        Skills are created/updated under tenant-prefixed display_titles
        (``{t8}-{name}``), so two tenants syncing the same-named skill get
        distinct MA resources.

        Args:
            client: Anthropic SDK client for MA API calls.
            http_client: httpx client for GitHub tarball download (injected).
            url: GitHub repo URL.
            branch: Git branch to fetch (default ``"main"``).
            path: Optional subdirectory to scope discovery to. Empty string means
                  discover from repo root.
            tenant_id: Owning tenant — determines the canonical title prefix.
            seeded_skill_names: Names ``sync_skills`` refuses because a
                default skill already owns them.
            is_admin: Whether the importer may replace an existing library
                skill (see ``sync_skills``).
            max_tarball_bytes: Raw tarball size cap passed through to ``fetch_repo``
    . Defaults to the safe 50 MiB constant.
            max_tarball_decompressed_bytes: Decompressed size cap passed through to
                ``fetch_repo``. Defaults to the safe 200 MiB constant.
            verify: Called with the skills found, before any is imported; it raises to stop
                the import. A confirmation uses it to import only what it was shown.
            sessions: Database sessions; with no Anthropic key the skills go to the
                team's catalog library through them (see ``sync_skills``). Always
                passed, since an install can lose its key.

        Raises:
            DaimonError: If ``path`` escapes the repo root or does not exist.
    """
    async with fetched_skills(
        http_client,
        url=url,
        branch=branch,
        path=path,
        token=token,
        max_tarball_bytes=max_tarball_bytes,
        max_tarball_decompressed_bytes=max_tarball_decompressed_bytes,
    ) as found:
        # Every import entry point takes the team gate before checking its plan or
        # publishing. A library edit takes this gate before its per-skill gate.
        gate = (
            nullcontext()
            if preview
            else skill_write_lock(sessions, tenant_id=tenant_id, skill_id="imports")
        )
        async with gate:
            if verify is not None:
                await verify(found)
            return await sync_skills(
                client,
                found,
                tenant_id=tenant_id,
                seeded_skill_names=seeded_skill_names,
                is_admin=is_admin,
                sessions=sessions,
            )
