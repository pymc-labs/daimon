"""The agent's keys on an OpenAI or Gemini reply: the `.env` a Claude session mounts.

The same rows, bytes and hash (`assemble_env_bytes`, `hash_env_bytes`), placed in the
provider's sandbox at `PATH`: OpenAI mounts files only under `/workspace`. Where a
Claude session mounts none (`agent_env_file` Off, no keys), or an admin turned
`provider_keys_file` off, or the reply is a self-helper's copy, there is none.
With Spaces On the file holds the keys the reply's place reaches, as a Claude session's
does (`space_reads.session_env_rows`); with no value for the switch a sandbox keeps the file
it holds (`TurnEnv.kept`). Logs name only the hash, never a key or its value.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from daimon.core.credential_env import assemble_env_bytes, session_env_key
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.sandbox_paths import WORKSPACE
from daimon.core.self_helpers import is_self_helper_thread
from daimon.core.session_snapshot import hash_env_bytes
from daimon.core.space_reads import KeyReach, session_env_rows
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.turn.prepare import ProviderPreparationRequest

#: Where an OpenAI or Gemini sandbox holds the keys file.
PATH = WORKSPACE.keys


@dataclass(frozen=True)
class EnvFile:
    body: bytes = field(repr=False)
    sha256: str


@dataclass(frozen=True)
class TurnEnv:
    """The keys file a provider reply's sandbox holds, and the keys that decided it."""

    file: EnvFile | None
    reach: KeyReach
    kept: bool = False
    """No value for the switch: the sandbox keeps the file it holds, and a new one gets none."""


async def agent_env_file(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    reach: KeyReach,
) -> EnvFile | None:
    """The `.env` a new session mounts for this agent at `reach`, or None for none.

    The rows `upload_env_and_mount` reads (`space_reads.session_env_rows`), less the GitHub
    tokens an App session leaves out.
    """
    async with sessionmaker() as session:
        rows = await session_env_rows(session, reach=reach, tenant_id=tenant_id, agent_id=agent_id)
    rows = [row for row in rows if session_env_key(row.key, exclude_github=True)]
    if not rows:
        return None
    body = assemble_env_bytes(rows)
    return EnvFile(body=body, sha256=hash_env_bytes(body))


def carries_keys(request: ProviderPreparationRequest) -> bool:
    """Whether this reply's OpenAI or Gemini sandbox holds the agent's keys file."""
    from daimon.core.features.snapshot import deployment_on_everywhere

    settings = request.deps.settings
    return (
        request.admission.toolset.env_file
        and not is_self_helper_thread(request.thread_id)
        and (
            settings is None
            or deployment_on_everywhere(
                settings, "provider_keys_file", request.answers_on or (request.platform,)
            )
        )
    )


async def turn_env_file(request: ProviderPreparationRequest) -> TurnEnv | None:
    """The keys file this provider reply's sandbox holds, or None where it holds none."""
    from daimon.core.session_preparation_stages import turn_key_reach

    if not carries_keys(request):
        return None
    tenant_id = request.tenant_id
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=request.admission.agent.id)
    reach = request.admission.key_reach or await turn_key_reach(
        request.deps.sessionmaker,
        request.admission,
        tenant_id=tenant_id,
        platform=request.platform,
        thread_id=request.thread_id,
    )
    if reach.mode == "none":
        return TurnEnv(None, reach, kept=True)
    file = await agent_env_file(
        request.deps.sessionmaker, tenant_id=tenant_id, agent_id=agent_id, reach=reach
    )
    return TurnEnv(file, reach)
