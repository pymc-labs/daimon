"""Hand a helper its files when its sandbox can't reach the turn's shared folder.

On Claude an environment may allow only some hosts, so the folder's commands would fail there
unless it allows Daimon's address or the agent has Daimon's own server. The files an ask names
are then uploaded and mounted into the helper's session, on each ask. What the helper saves as
an output comes back without its network. A self-hosted helper gets them in its workspace, and
OpenAI's and Gemini's sandboxes are set up to reach Daimon.
"""

from __future__ import annotations

import asyncio
import mimetypes
import re
import shlex
import uuid
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import PurePosixPath

import structlog
from daimon.core.channel_environments import sandbox_reaches
from daimon.core.media.files import WorkspaceFile
from daimon.core.mux_backend import managed_agents
from daimon.core.mux_compat import legacy_call
from daimon.core.sandbox_paths import CLAUDE, CLAUDE_UPLOADS
from daimon.core.session_ports_compat import add_session_file_record
from daimon.core.session_snapshot import session_mcp_servers
from daimon.core.stores.pending_file_deletes import enqueue_pending_file_delete
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from mux.contracts.ids import Scope
from mux.profiles import MANAGED_AGENTS

log = structlog.get_logger(__name__)


def _profile(admission: Admission) -> str:
    revision = admission.backend_revision
    return MANAGED_AGENTS.profile_id if revision is None else revision.profile


def reaches_daimon(deps: TurnDeps, admission: Admission, *, tenant_id: uuid.UUID) -> bool:
    """Whether the sandbox of an admitted turn reaches Daimon's own address."""
    assert deps.mcp.app_root_url is not None, "a folder has an address"
    servers = session_mcp_servers(
        admission.agent,
        frozenset(),
        tool_safety=deps.tool_safety,
        public_url=deps.public_url,
        toolset=admission.toolset,
    )
    return sandbox_reaches(
        admission.environment,
        deps.mcp.app_root_url,
        tenant_id=tenant_id,
        profile=_profile(admission),
        servers=[server.url for server in servers],
    )


def needs_mounts(deps: TurnDeps, admission: Admission, *, tenant_id: uuid.UUID) -> bool:
    """Whether a helper gets its files mounted instead of the folder's commands."""
    return _profile(admission) == MANAGED_AGENTS.profile_id and not reaches_daimon(
        deps, admission, tenant_id=tenant_id
    )


@dataclass(frozen=True)
class Mounted:
    """An ask's files as they reached the helper's session: where each is, and those that
    could not be given."""

    paths: tuple[str, ...] = ()
    left_out: tuple[str, ...] = ()

    def words(self, asker: str, *, limit: int) -> str:
        """The part of a helper's message about its files. Pure."""
        text = ""
        if self.paths:
            listed = "\n".join(f"  {shlex.quote(path)}" for path in self.paths[:limit])
            if len(self.paths) > limit:
                listed += f"\n  and {len(self.paths) - limit} more beside them"
            text += f"\n\nFiles {asker} gave you:\n{listed}"
        if self.left_out:
            shown = ", ".join(self.left_out[:limit])
            if len(self.left_out) > limit:
                shown += f" and {len(self.left_out) - limit} more"
            text += f"\n\nThese files could not be given to you, so say so in your reply: {shown}."
        return (
            f"{text}\n\nYou can't open the folder {asker} shares with its helpers from here. "
            f"A file you save in {CLAUDE.outputs} is added to it when you finish."
        )


async def _body(content: bytes) -> AsyncIterator[bytes]:
    yield content


async def mount_files(
    deps: TurnDeps,
    session_id: str,
    files: Sequence[WorkspaceFile],
    *,
    ask_id: uuid.UUID,
    scope: Scope,
    delete_after: datetime,
    cancel: asyncio.Event,
) -> Mounted:
    """Upload an ask's files and mount them into the helper's session, each under the ask's own
    directory. The uploads are deleted after `delete_after`, when no helper runs any more."""
    paths: list[str] = []
    left_out: list[str] = []
    artifacts = managed_agents(deps.anthropic, scope=scope).artifacts
    for file in files:
        if cancel.is_set():
            break
        # Whatever a provider makes of odd characters in a path, the helper finds these.
        inside = re.sub(r"[^A-Za-z0-9._/-]+", "_", file.name)
        path = f"/shared/{ask_id.hex[:8]}/{inside}"
        try:
            content = await file.read()
            if content is None:
                left_out.append(file.name)
                continue
            uploaded = await legacy_call(
                artifacts.upload(
                    scope,
                    _body(content),
                    filename=PurePosixPath(inside).name,
                    media_type=mimetypes.guess_type(file.name)[0] or "application/octet-stream",
                    key=uuid.uuid4().hex,
                )
            )
            async with deps.sessionmaker.begin() as session:
                await enqueue_pending_file_delete(
                    session, file_id=uploaded.ref.id, delete_after=delete_after
                )
            await add_session_file_record(
                deps.anthropic,
                session_id,
                file_id=uploaded.ref.id,
                mount_path=path,
                scope=scope,
            )
        # The helper is told which file it did not get; its turn still runs.
        except Exception as error:
            log.warning("helpers.mount_failed", err_type=type(error).__name__, exc_info=error)
            left_out.append(file.name)
            continue
        # Claude mounts every path below its uploads directory.
        paths.append(f"{CLAUDE_UPLOADS}{path}")
    return Mounted(tuple(paths), tuple(left_out))
