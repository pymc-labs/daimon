"""What a private job's contained run is given, before any provider is asked for anything.

The builder uses the functions that later decide each call of the run: the private list cut by
its agent's session tools (`private_tool_names`), and the attached servers it may read through
`use_tool` (`private_use`). So a run is never prepared with less than its calls are allowed,
and the live rules may only take from it.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from daimon.core.connections.agent_use import UNCHECKED, AgentUse, agent_use, owner_turn
from daimon.core.connections.model import Refused
from daimon.core.contained_run import ContainedRun, RunIdentity
from daimon.core.errors import TurnError
from daimon.core.features.model_input import may_read_skills
from daimon.core.mux_backend import resource_scope
from daimon.core.private_job import attached_reads, private_tool_names, private_use
from daimon.core.routine_place import live_routine_place
from daimon.core.skill_loading import (
    READ_LANES,
    SKILL_LOADER_TOOLS,
    SkillUnreadable,
    fetch_loadable_skill,
)
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall
from daimon.core.turn.approvals import channel_for_tool_rules
from daimon.core.turn.session_skills import open_skills, pinned_skills, read_blip
from daimon.core.turn.unattended import unattended_agent_decider
from mux.contracts.ids import SkillRef

if TYPE_CHECKING:
    from anthropic import AsyncAnthropic
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.call_place import CallPlace
    from daimon.core.config import Settings
    from daimon.core.features.model_input import SessionToolset
    from daimon.core.session_snapshot import MaSkill
    from daimon.core.turn.posture import ToolCallDecider
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

KIND = "private_job"


async def private_run_policy(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    skills: Sequence[MaSkill],
    toolset: SessionToolset,
    routine_id: uuid.UUID,
    execution_id: uuid.UUID,
    platform: str,
    scope_id: str,
) -> tuple[ContainedRun, RunIdentity]:
    """The policy and the identity of one private fire. It has no built-in and dials no server,
    and none of its `skills`, all that a session of the agent would have here, is attached;
    `toolset` is what the place changes in such a session's tools.

    Its personal reads are given before the run is proven: until then every call of one is
    refused (`attached_reads`, `routine_approval.private_run`)."""
    public_url = settings.mcp.public_url
    if public_url is None:
        raise ValueError("a contained run needs Daimon's own server")
    pins, unread = await _carried(
        sessions, anthropic, agent, skills, tenant_id=tenant_id, account_id=account_id
    )
    names = private_tool_names(
        agent,
        settings.tool_safety,
        public_url=str(public_url),
        toolset=toolset,
        loads_skills=bool(pins),
        saved=None,
    )
    async with sessions() as session:
        place = await live_routine_place(
            session, settings, tenant_id=tenant_id, routine_id=routine_id,
            execution_id=execution_id, platform=platform, started_private=True,
        )  # fmt: skip
    names = await _let_through(
        unattended_agent_decider(
            settings.tool_safety,
            sessions,
            tenant_id=tenant_id,
            agent_id=agent.id,
            server_urls={DAIMON_SERVER_NAME: str(public_url)},
            public_url=str(public_url),
            channel_id=channel_for_tool_rules(
                platform=platform, channel_id=place.room_id, private_dm_id=None
            ),
        ),
        names,
    )
    if pins and not names >= SKILL_LOADER_TOOLS:
        # A rule keeps the loader from the run, and nothing else gives it a skill.
        names -= SKILL_LOADER_TOOLS
        unread, pins = (*unread, *(skill_id for skill_id, _ in pins)), ()
    reads: Mapping[str, tuple[str, frozenset[str]]] = {}
    if "use_tool" in names:
        reads = await _attached_reads(
            sessions, settings, place, agent_id=agent.id
        )  # fmt: skip
    return (
        ContainedRun(
            KIND,
            names,
            frozenset(),
            pins,
            (),
            tuple((server, tools) for server, (_, tools) in sorted(reads.items())),
            agent_id=agent.id,
            own_url=str(public_url),
            definition_urls=tuple((server, url) for server, (url, _) in sorted(reads.items())),
            connection_servers=tuple(sorted(reads)),
            agent_name=agent.name,
            skills_left_out=unread,
        ),
        RunIdentity(KIND, execution_id, tenant_id, account_id, agent.id, scope_id, platform),
    )


def _undecided(what: str) -> TurnError:
    """The busy error for what could not be read: only a rule that was read takes something from
    the whole run, so this fire fails and a later one asks again."""
    return TurnError(kind="upstream", message=f"{what} could not be read for a private run")


async def _let_through(decide: ToolCallDecider, names: frozenset[str]) -> frozenset[str]:
    """Those of Daimon's tools that a run nobody attends may call as the rules are now, whether
    or not its agent asks a person first: the same is asked again of each call. No argument
    changes the answer for a tool of the private list."""
    kept: set[str] = set()
    for name in sorted(names):
        call = ToolCall(tool_use_id="prepare", server_name=DAIMON_SERVER_NAME, tool_name=name)
        decided = await decide(call)
        if decided.allow:
            kept.add(name)
        elif decided.verdict is not None and decided.verdict.unread:
            raise _undecided("a rule of its tools")
    return frozenset(kept)


async def _carried(
    sessions: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    agent: BetaManagedAgentsAgent,
    skills: Sequence[MaSkill],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> tuple[tuple[tuple[str, str], ...], tuple[str, ...]]:
    """Each skill at the version the run reads until it ends, and those it goes without: one
    whose version, pinned or latest, cannot be read (`fetch_loadable_skill`), a built-in with
    no open copy (`open_skills`), or all of them when its agent may read none
    (`may_read_skills`)."""
    if not may_read_skills(agent):
        return (), tuple(sorted(skill.skill_id for skill in skills))
    copies, missing = await open_skills(
        sessions, tenant_id, (s.skill_id for s in skills if s.type != "custom")
    )
    own = (
        SkillRef(id=s.skill_id, version=s.version, source="custom")
        for s in skills
        if s.type == "custom"
    )
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(account_id))
    # The version the agent itself names stands before a built-in's copy of the same skill.
    found = {pin.id: pin.version for pin in await pinned_skills(anthropic, scope, (*copies, *own))}
    unread = {skill_id for skill_id, version in found.items() if version in (None, "latest")}
    unread |= {loss.removeprefix("skill:") for loss in missing}
    pins = {i: str(version) for i, version in found.items() if i not in unread}
    lanes = asyncio.Semaphore(READ_LANES)

    async def unreadable(skill_id: str, version: str) -> str | None:
        try:
            async with lanes:
                await fetch_loadable_skill(anthropic, scope, skill_id, version)
        except SkillUnreadable as error:
            # A list that was read and does not name the version has no cause.
            if (why := error.__cause__) and (busy := read_blip(why)) is not None:
                raise busy from error
            return skill_id
        return None

    checked = await asyncio.gather(*(unreadable(*pin) for pin in pins.items()))
    unread |= {skill_id for skill_id in checked if skill_id is not None}
    return tuple(pin for pin in pins.items() if pin[0] not in unread), tuple(sorted(unread))


async def _attached_reads(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    place: CallPlace,
    *,
    agent_id: str,
) -> dict[str, tuple[str, frozenset[str]]]:
    """Each attached server the job reaches as its owner, with its address and its reads."""
    if not place.private_job:
        raise ValueError("the run's private job is gone")
    async with sessions() as session:
        turn = await owner_turn(session, place, agent_id)
    use = await agent_use(sessions, settings, turn, now=datetime.now(UTC))
    if use == Refused(UNCHECKED):
        raise _undecided("its connections")
    if not isinstance(use, AgentUse):
        return {}
    attached = attached_reads(settings)
    held = private_use(use, attached)
    found: dict[str, tuple[str, frozenset[str]]] = {}
    for reach in (*held.usable, *held.by_name):
        server = reach.connection.signed_server or ""
        # Two connections of one server: the live check takes neither (`_live_connections`).
        if server in found and found[server][0] != reach.connection.url:
            raise ValueError("one attached server has two addresses")
        found[server] = reach.connection.url, attached[server]
    if use.spaces_failed and any(
        reads and server not in found for server, reads in attached.items()
    ):
        raise _undecided("who shares a connection")
    return found


__all__ = ["private_run_policy"]
