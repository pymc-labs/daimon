"""Carry out a server move while everything is stopped, or put its agents back.

The order makes a stopped run safe. The agents are saved to a file, then every rule commits in
one transaction, then the agents change one at a time. A rule names the new server's address,
so it does nothing for an agent still on the old one, and no agent reaches the new server
before its rules are there. Running the command again finishes a run that stopped.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsMCPToolset
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.authz import Subject
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent, update_agent
from daimon.core.stores.agent_tool_rules import set_rule
from daimon.core.stores.worker_ownership import running_work
from pydantic import BaseModel, ValidationError

from .names import Table
from .swap import AgentPlan, SwapPlan, build_plan, render_plan, safe
from .swap_report import IncompleteSwapRead

Out = Callable[[str], None]


class AgentSettings(BaseModel):
    """The part of an agent the move writes, as the provider returns it."""

    system: str | None
    mcp_servers: list[dict[str, Any]]
    tools: list[dict[str, Any]]


class SavedAgent(BaseModel):
    id: str
    name: str
    version: int
    before: AgentSettings
    after: AgentSettings


class SavedCopy(BaseModel):
    tenant: uuid.UUID
    agents: list[SavedAgent]


def _settings(agent: BetaManagedAgentsAgent) -> AgentSettings:
    return AgentSettings(
        system=agent.system,
        mcp_servers=[server.model_dump(mode="json") for server in agent.mcp_servers],
        tools=[tool.model_dump(mode="json", exclude_none=True) for tool in agent.tools],
    )


def _moved(plan: AgentPlan) -> SavedAgent:
    """The agent without its old servers and their toolsets, and with the new tool names."""
    agent, old = plan.agent, plan.saved.source_names
    kept = agent.model_copy(
        update={
            "system": agent.system and plan.replacement,
            "mcp_servers": [server for server in agent.mcp_servers if server.name not in old],
            "tools": [
                tool
                for tool in agent.tools
                if not (
                    isinstance(tool, BetaManagedAgentsMCPToolset) and tool.mcp_server_name in old
                )
            ],
        }
    )
    return SavedAgent(
        id=agent.id,
        name=agent.name,
        version=agent.version,
        before=_settings(agent),
        after=_settings(kept),
    )


async def _write(
    rt: CliRuntime, tenant: uuid.UUID, agent: SavedAgent, version: int, wanted: AgentSettings
) -> None:
    # A reviewed swap and its saved copy contain only provider-hosted agents.
    # The provider refuses the update when the agent is no longer at `version`.
    await update_agent(
        rt.anthropic,
        agent.id,
        version=version,
        payload={
            "system": wanted.system,
            "mcp_servers": wanted.mcp_servers,
            "tools": wanted.tools,
        },
        scope=resource_scope(tenant_id=str(tenant)),
        records=None,
    )


def _save_copy(copy: SavedCopy, receiver: str) -> Path:
    path = Path.cwd() / f"swap-server-{receiver}-{datetime.now(UTC):%Y%m%dT%H%M%S%f}Z.json"
    # The prompts are private: for this user only, and never over an earlier copy.
    handle = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(handle, "w", encoding="utf-8") as file:
        file.write(copy.model_dump_json(indent=2))
        file.flush()
        os.fsync(file.fileno())
    return path


async def _stopped(rt: CliRuntime, out: Out) -> bool:
    async with rt.sessionmaker() as session:
        counts = await running_work(session)
    kinds = ("process lock", "conversation", "long job")
    running = [
        f"{n} {kind}{'s' if n > 1 else ''}" for n, kind in zip(counts, kinds, strict=True) if n
    ]
    if running:
        out(f"Stop everything first. Still running: {', '.join(running)}. Nothing was written.")
    return not running


async def _apply(rt: CliRuntime, out: Out, plan: SwapPlan, sources: list[str], names: Table) -> int:
    tenant, receiver = plan.report.tenant_id, plan.registration.name
    moving = [_moved(agent) for agent in plan.agents if agent.saved.source_names]
    rules = [move.move.target for move in plan.moves if move.move.target is not None]
    if not moving and not rules:
        out("Nothing is left to move. Nothing was written.")
        return 0
    if moving:
        try:
            path = _save_copy(SavedCopy(tenant=tenant, agents=moving), receiver)
        except OSError as exc:
            kind = type(exc).__name__
            out(f"Could not save a copy of the agents ({kind}). Nothing was written.")
            return 1
        out("Saved the agents as they are now. To undo:")
        out(f"daimon cutover swap-server --restore {path}")

    try:
        async with rt.sessionmaker.begin() as session:
            for rule in rules:
                await set_rule(
                    session,
                    tenant_id=tenant,
                    agent_id=rule.agent_id,
                    agent_name=rule.agent_name,
                    channel_id=rule.channel_id,
                    tool_key=rule.tool_key,
                    server_url=rule.server_url,
                    rule=rule.rule.rule,
                    scope=rule.rule.scope,
                    expected_revision=rule.expected_revision,
                    set_by=f"cli:{rt.settings.cli.local_user}",
                    actor=Subject(is_admin=True, operator=True),
                )
    except Exception as exc:
        kind = type(exc).__name__
        out(f"Could not save the rules ({kind}). No agent was changed. Run the command again.")
        return 1
    out(f"Saved {len(rules)} rules.")

    for done, agent in enumerate(moving):
        who = safe(f"{agent.name} ({agent.id})")
        try:
            await _write(rt, tenant, agent, agent.version, agent.after)
        except Exception as exc:
            out(
                f"Stopped at {who}: {type(exc).__name__}. {done} of {len(moving)} agents moved "
                "before it, and every rule is saved. Keep everything stopped. Run the command "
                "again to finish, or undo with the saved copy."
            )
            return 1
        out(f"Moved {who}.")

    try:
        left = await build_plan(rt, sources, receiver, names)
        lines, code = render_plan(left, dry_run=False)
    except Exception as exc:
        out(
            "Every rule and agent above is saved, but the result could not be checked "
            f"({type(exc).__name__}). Run the command again."
        )
        return 1
    if (
        code
        or any(agent.saved.source_names for agent in left.agents)
        or any(move.move.target is not None for move in left.moves)
    ):
        for line in lines:
            out(line)
        out("The move is not finished. Keep everything stopped and run the command again.")
        return 1
    out("Done. No agent and no rule is left to move.")
    return 0


async def run_swap(
    rt: CliRuntime,
    out: Out,
    sources: list[str],
    target: str,
    names: Table,
    *,
    dry_run: bool,
) -> int:
    """Print the plan, and unless this is a dry run carry it out when nothing stops it."""
    try:
        if not dry_run and not await _stopped(rt, out):
            return 1
        plan = await build_plan(rt, sources, target, names)
        lines, code = render_plan(plan, dry_run=dry_run)
    except IncompleteSwapRead as exc:
        out(safe(f"{exc} Nothing was written."))
        return 1
    except Exception:
        out("Could not complete the swap report. Nothing was written.")
        return 1
    for line in lines:
        out(line)
    if dry_run:
        return code
    if code:
        out("Some of the lines above need a person before the move. Nothing was written.")
        return code
    return await _apply(rt, out, plan, sources, names)


async def run_restore(rt: CliRuntime, out: Out, path: Path) -> int:
    """Put back each agent the move changed. The rules it saved stay: they name only the new
    server."""
    try:
        if not await _stopped(rt, out):
            return 1
        copy = SavedCopy.model_validate_json(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValidationError):
        out("Could not read the saved copy. Nothing was written.")
        return 1
    except Exception:
        out("Could not check that everything is stopped. Nothing was written.")
        return 1
    left = 0
    for agent in copy.agents:
        who = safe(f"{agent.name} ({agent.id})")
        try:
            # Resolve saved agent IDs in the provider that the swap writes to.
            now = await retrieve_agent(
                rt.anthropic,
                agent.id,
                scope=resource_scope(tenant_id=str(copy.tenant)),
                records=None,
            )
            held = _settings(now)
            if held != agent.before:
                if now.version != agent.version + 1 or held != agent.after:
                    out(
                        f"{who} was changed after the move and stays as it is. "
                        "If a later move saved a newer file, use that one."
                    )
                    left += 1
                    continue
                await _write(rt, copy.tenant, agent, now.version, agent.before)
        except Exception as exc:
            out(f"Could not put {who} back: {type(exc).__name__}. Run the command again.")
            left += 1
            continue
        out(f"{who} is back as it was.")
    return 1 if left else 0
