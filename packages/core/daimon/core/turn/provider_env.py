"""The agent's keys on an OpenAI, Gemini or self-hosted reply: the `.env` a Claude session mounts.

The same rows, bytes and hash (`assemble_env_bytes`, `hash_env_bytes`), placed in the
provider's sandbox at `PATH`: OpenAI mounts files only under `/workspace`. A self-hosted
reply sends the text with the turn and the harness writes `~/.daimon/.env`. Where a
Claude session mounts none (`agent_env_file` Off, no keys), or an admin turned
`provider_keys_file` off, or the reply is a self-helper's copy or a turn of an isolated
agent chat conversation (`isolated_chat`), there is none.
Logs name only the hash, never a key or its value.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from daimon.core.credential_env import assemble_env_bytes, key_mode, withheld_keys
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.sandbox_paths import WORKSPACE
from daimon.core.self_helpers import is_self_helper_thread
from daimon.core.session_snapshot import hash_env_bytes
from daimon.core.stores.agent_files import list_agent_files
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.turn.prepare import ProviderPreparationRequest

#: Where an OpenAI or Gemini sandbox holds the keys file.
PATH = WORKSPACE.keys


@dataclass(frozen=True)
class EnvFile:
    body: bytes = field(repr=False)
    sha256: str


async def agent_env_file(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> EnvFile | None:
    """The `.env` a session mounts for this agent, or None for an agent with no keys.

    The tenant-scoped rows `upload_env_and_mount` reads, less the GitHub tokens an
    App session leaves out.
    """
    async with sessionmaker() as session:
        rows = await list_agent_files(session, tenant_id=tenant_id, agent_id=agent_id)
        github = await key_mode(session, tenant_id, agent_id) if rows else "app"
    rows = [row for row in rows if row.key not in withheld_keys(rows, github)]
    if not rows:
        return None
    body = assemble_env_bytes(rows, github=github)
    return EnvFile(body=body, sha256=hash_env_bytes(body))


def carries_keys(request: ProviderPreparationRequest) -> bool:
    """Whether this reply's OpenAI, Gemini or self-hosted sandbox holds the agent's keys file."""
    from daimon.core.features.snapshot import deployment_on_everywhere
    from daimon.core.turn.isolated_chat import isolated_chat

    settings = request.deps.settings
    return (
        request.admission.toolset.env_file
        and not is_self_helper_thread(request.thread_id)
        and not isolated_chat(request.admission)
        and (
            settings is None
            or deployment_on_everywhere(
                settings, "provider_keys_file", request.answers_on or (request.platform,)
            )
        )
    )


async def turn_env_file(request: ProviderPreparationRequest) -> EnvFile | None:
    """The keys file this provider reply's sandbox holds, or None for none."""
    if not carries_keys(request):
        return None
    tenant_id = request.tenant_id
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=request.admission.agent.id)
    return await agent_env_file(request.deps.sessionmaker, tenant_id=tenant_id, agent_id=agent_id)
