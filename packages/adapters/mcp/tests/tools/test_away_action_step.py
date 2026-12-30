"""`replace_away_statuses` from an Action step: only the running step of an admin's workflow
may call it, and no other caller is shown it."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware import capability_gate
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.admin_steps import NOT_ADMIN, UNCHECKED
from daimon.core.own_tools import ACTION_STEP_TOOLS, ADMIN_STEP_TOOLS
from daimon.core.stores import away as away_store
from daimon.core.stores.domain import Role
from daimon.testing.admin_facts import DiscordTeam, make_discord_team
from daimon.testing.sim.network import ProviderNetwork
from daimon.testing.workflows import World, make_world
from sqlalchemy.ext.asyncio import AsyncSession

from ..test_artifact_lock_action import _Seat  # pyright: ignore[reportPrivateUsage]

TOOL = "replace_away_statuses"
NOW = datetime.now(UTC)
STATUS = {
    "platform_user_id": "42",
    "kind": "away",
    "starts_at": (NOW - timedelta(days=1)).isoformat(),
    "ends_at": (NOW + timedelta(days=1)).isoformat(),
}
ARGS: dict[str, Any] = {"source": "cal", "statuses": [STATUS]}
SAVE = {"kind": "action", "tool": f"daimon-mcp/{TOOL}", "args": ARGS}


def test_every_admin_only_own_tool_is_one_an_action_step_may_call() -> None:
    assert set(ACTION_STEP_TOOLS) >= ADMIN_STEP_TOOLS


async def _save(db_session: AsyncSession, team: DiscordTeam, account: uuid.UUID) -> World:
    return await make_world(db_session, {"a": SAVE}, "a", tenant=team.tenant)


def _runtime(world: World) -> McpRuntime:
    """What the tool and the gate read of the runtime: the database and the settings."""
    return cast(McpRuntime, SimpleNamespace(session_factory=world.sm, settings=world.settings))


def _step(world: World, account: uuid.UUID, claimed: Any) -> AuthIdentity:
    return AuthIdentity(
        account_id=account,
        tenant_id=world.tenant_id,
        role=Role.USER,
        platform="discord",
        workflow_run_id=claimed.step.run_id,
        execution_id=claimed.step.id,
        action_step=True,
    )


async def _call(world: World, auth: AuthIdentity) -> tuple[bool, str]:
    """Call the tool as the step's credential, behind the step's gate; (refused, text)."""
    from daimon.adapters.mcp.tools.away import register_away_tools
    from fastmcp import Client, FastMCP

    runtime = _runtime(world)
    assert await capability_gate.step_refusal(runtime, auth, TOOL, ARGS) is None
    mcp = FastMCP("t")
    mcp.add_middleware(_Seat(auth))
    register_away_tools(mcp, runtime)
    async with Client(mcp) as client:
        raw = await client.call_tool_mcp(TOOL, ARGS)
    return raw.is_error, str(raw.content[0].text)  # type: ignore[union-attr]


async def _away(world: World) -> dict[str, Any]:
    async with world.sm() as session:
        return await away_store.away_at(
            session,
            tenant_id=world.tenant_id,
            platform="discord",
            user_ids=["42"],
            now=datetime.now(UTC),
        )


async def test_an_admins_step_saves_a_member_and_an_unreachable_platform_are_told_why(
    db_session: AsyncSession,
) -> None:
    team = await make_discord_team(db_session)
    world = await _save(db_session, team, team.owner.account_id)
    await world.grant_all()
    with ProviderNetwork({team.discord.host: team.discord}).installed():
        for account, error, text in (
            (team.member.account_id, True, NOT_ADMIN),
            (team.owner.account_id, False, None),
        ):
            run = await world.run_by(account)
            auth = _step(world, account, await world.claim(run.id, "a"))
            refused, said = await _call(world, auth)
            assert refused is error, said
            if text is not None:
                assert said == text and not await _away(world), "nothing changed"
        assert await _away(world), "the admin's step saved the list"
        team.discord.down = True
        run = await world.run_by(team.owner.account_id)
        auth = _step(world, team.owner.account_id, await world.claim(run.id, "a"))
        refused, said = await _call(world, auth)
        assert refused and said == UNCHECKED and said.endswith("Try again."), said


async def test_a_step_that_is_not_the_running_save_cannot_call_it(
    db_session: AsyncSession,
) -> None:
    team = await make_discord_team(db_session)
    world = await make_world(
        db_session,
        {"a": {"kind": "action", "tool": "daimon-mcp/read_window", "args": {}}},
        "a",
        tenant=team.tenant,
    )
    await world.grant_all()
    run = await world.run_by(team.owner.account_id)
    auth = _step(world, team.owner.account_id, await world.claim(run.id, "a"))
    refusal = await capability_gate.step_refusal(_runtime(world), auth, TOOL, {})
    assert refusal == "This workflow step calls only its own tool."
