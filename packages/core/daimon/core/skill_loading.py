"""Dynamic skills: the custom skills a chat session loads when it needs them.

A skill feature set to Dynamic (`registry.DYNAMIC`) leaves its custom skills off a session
that can reach the loader (`loader_reaches`) and records them as the session's
`loadable_skills`; the agent is told their names (`loadable_skills_notice`) and reads
them through Daimon's loader tools (`SKILL_LOADER_TOOLS`). Built-in skills always attach.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final

import anthropic
import structlog
from daimon.core.mux_compat import download_skill_version, list_skill_versions
from daimon.core.skills.ingest import SkillIngestError, retained_archive_files
from daimon.core.stores.agent_daimon_tools import enabled_daimon_tools
from daimon.core.stores.thread_sessions import get_live_session_by_grant
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from mux.contracts.errors import ScopeViolation
from mux.errors import ProviderError

if TYPE_CHECKING:
    import uuid

    from anthropic import AsyncAnthropic
    from anthropic.types.beta import BetaManagedAgentsAgent
    from anthropic.types.beta.skills import VersionListResponse
    from daimon.core.config import McpSettings
    from daimon.core.features.model_input import SessionToolset
    from daimon.core.features.session_identity import SessionIdentity
    from daimon.core.turn.admission import Admission
    from mux.contracts.ids import Scope
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

SKILL_LOADER_TOOLS: Final = frozenset({"list_loadable_skills", "load_skill"})
_LANES: Final = 4  # skill reads in flight at once
_UNREADABLE = (anthropic.APIError, ProviderError, ScopeViolation, SkillIngestError)


class SkillUnreadable(Exception):
    """The provider would not give this skill's files."""


@dataclass(frozen=True)
class LoadableSkill:
    skill_id: str
    version: str
    """The concrete version served: the pinned one, or the newest for `latest`."""
    name: str
    description: str


def loader_reaches(
    agent: BetaManagedAgentsAgent,
    mcp: McpSettings | None,
    *,
    account_id: uuid.UUID | None,
    toolset: SessionToolset,
    rule_tools: frozenset[str] = frozenset(),
) -> bool:
    """Whether a session created now can call the loader: it mounts Daimon's tools under the
    caller's own credential, which names the session (`chat_session_id`), and its agent neither
    picks those tools one by one (`enabled_daimon_tools`) nor has a rule that asks or denies on
    one (`rule_tools`, `daimon_rule_tools_for`), either of which could keep the loader out.
    Each input is the agent's, the place's or the session's own account, so it holds across
    a session's turns; a change to one replaces the session, as any skill change does."""
    return (
        not rule_tools
        and mcp is not None
        and mcp.public_url is not None
        and mcp.jwt_secret is not None
        and account_id is not None
        and toolset.daimon_tools
        and any(server.name == DAIMON_SERVER_NAME for server in agent.mcp_servers)
        and enabled_daimon_tools([tool.model_dump(mode="json") for tool in agent.tools]) is None
    )


def session_identity(admission: Admission, mcp: McpSettings | None) -> SessionIdentity:
    """What a chat session created now for `admission` is built with, the loader included."""
    account = None if admission.shared_owner is not None else admission.account_id
    reaches = loader_reaches(
        admission.agent,
        mcp,
        account_id=account,
        toolset=admission.toolset,
        rule_tools=admission.daimon_rule_tools,
    )
    return replace(admission.identity, loads_skills=reaches)


async def recorded_loadable_skills(
    factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    chat_session_id: str | None,
) -> tuple[tuple[str, str], ...]:
    """The loadable skills recorded on the caller's live session that `chat_session_id` names;
    empty for any other caller. What the loader serves and shows itself for."""
    if account_id is None or chat_session_id is None:
        return ()
    async with factory() as session:
        row = await get_live_session_by_grant(
            session, tenant_id=tenant_id, account_id=account_id, chat_session_id=chat_session_id
        )
    config = None if row is None else row.effective_config
    return () if config is None else config.loadable_skills


async def fetch_loadable_skill(
    client: AsyncAnthropic, scope: Scope, skill_id: str, version: str
) -> LoadableSkill:
    """Name, description and concrete version of one skill; raises `SkillUnreadable`.

    A pinned version is read until it is found; `latest` is the newest of the first page,
    as the agent editor reads it (`agent_skill_files.concrete_version`)."""
    from daimon.core.agent_skill_files import version_order  # it imports the agent editor

    latest = version == "latest"
    held: list[VersionListResponse] = []
    try:
        async for row in list_skill_versions(
            client, skill_id, limit=100 if latest else None, scope=scope
        ):
            if latest or row.version == version:
                held.append(row)
            if held and not latest:
                break
    except _UNREADABLE as exc:
        raise SkillUnreadable(skill_id) from exc
    if not held:
        raise SkillUnreadable(skill_id)
    row = max(held, key=lambda r: version_order(r.version))
    return LoadableSkill(skill_id, row.version, row.name, row.description)


async def fetch_loadable_skills(
    client: AsyncAnthropic, scope: Scope, skills: Sequence[tuple[str, str]]
) -> tuple[LoadableSkill, ...]:
    """`fetch_loadable_skill` for each; one that cannot be read keeps its id as its name."""

    lanes = asyncio.Semaphore(_LANES)

    async def one(skill_id: str, version: str) -> LoadableSkill:
        try:
            async with lanes:
                return await fetch_loadable_skill(client, scope, skill_id, version)
        except SkillUnreadable:
            log.warning("skill_loading.describe_failed", skill_id=skill_id)
            return LoadableSkill(skill_id, version, skill_id, "")

    return tuple(await asyncio.gather(*(one(*skill) for skill in skills)))


async def fetch_skill_files(
    client: AsyncAnthropic, scope: Scope, skill: LoadableSkill
) -> dict[str, bytes]:
    """Every file of `skill` at its concrete version; raises `SkillUnreadable`."""
    try:
        data = await download_skill_version(client, skill.skill_id, skill.version, scope=scope)
        return retained_archive_files(data)
    except _UNREADABLE as exc:
        raise SkillUnreadable(skill.skill_id) from exc


def servable_text(body: bytes) -> str | None:
    """A file's text when it is UTF-8 and within `MAX_EDIT_BYTES`; None otherwise."""
    from daimon.core.agent_skill_files import MAX_EDIT_BYTES

    if len(body) > MAX_EDIT_BYTES:
        return None
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        return None
