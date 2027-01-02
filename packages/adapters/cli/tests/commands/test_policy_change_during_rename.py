"""An operator's change of the access policy that meets an agent's rename keeps the rename."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from io import StringIO
from typing import Any

import pytest
import typer
from daimon.adapters.cli.commands.channels import (
    agents_rule_invoker_roles,
    agents_rule_set,
    channels_rule_set,
)
from daimon.adapters.cli.commands.channels_team_room import team_room_clear_all, team_room_set
from daimon.adapters.cli.commands.features import features_set
from daimon.adapters.cli.commands.tenants import tenants_access_policy_set
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.tenant import TenantSelector
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import Settings
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.policy_races import ASSISTANT, change_during_rename, stored_policy
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed

GUILD = "900000000000000777"
CHANNEL = "900000000000000778"
ROLE = "900000000000000779"
WHERE = {"platform": "discord", "workspace_id": GUILD}
Command = Callable[..., Awaitable[None]]
COMMANDS: dict[str, tuple[Command, dict[str, Any]]] = {
    "tenants access-policy set": (
        tenants_access_policy_set,
        {"platform": "discord", "external_id": GUILD, "invoker": ["900000000000000780"]},
    ),
    "tenants access-policy set --clear": (
        tenants_access_policy_set,
        {"platform": "discord", "external_id": GUILD, "clear": True, "drop_agent_rules": True},
    ),
    "channels rule set": (channels_rule_set, {**WHERE, "channel_id": CHANNEL, "writers": "none"}),
    "channels rule set --category": (
        channels_rule_set,
        {**WHERE, "channel_id": CHANNEL, "writers": "none", "category": True},
    ),
    "agents rule set": (
        agents_rule_set,
        {**WHERE, "agent_name": "shared", "runs_in": [CHANNEL]},
    ),
    "agents rule invoker-roles": (
        agents_rule_invoker_roles,
        {**WHERE, "agent_name": "shared", "roles": [ROLE]},
    ),
    "channels team-room clear": (
        team_room_set,
        {"guild_id": GUILD, "channel_id": CHANNEL, "on": False},
    ),
    "channels team-room clear --all": (team_room_clear_all, {"guild_id": GUILD}),
    "features set approvals": (
        features_set,
        {
            "selector": TenantSelector(tenant_id=None, guild_id=GUILD),
            "key": "approvals",
            "value": "off",
            "reason": "unattended writes",
            "tier": None,
            "agent": None,
            "channel": None,
            "thread": None,
        },
    ),
}


@pytest.mark.parametrize("name", COMMANDS)
async def test_a_command_that_starts_during_a_rename_is_refused_and_keeps_it(
    schema_sessionmaker: async_sessionmaker[AsyncSession], name: str
) -> None:
    command, options = COMMANDS[name]
    async with schema_sessionmaker.begin() as session:
        tenant = await make_tenant(session, **WHERE)
        rooms = (CHANNEL, "900000000000000781") if "team-room" in name else ()
        policy = TenantAccessPolicy(internal_role_ids=(ROLE,), team_room_ids=rooms)
        await seed_access_policy(session, tenant_id=tenant.id, policy=policy)
    state = FakeMAState()
    shared = ma_agent(id="agent_shared", name="shared", tenant_id=tenant.id)
    state.agents[shared.id] = shared.model_dump(mode="json")
    rt = build_cli_runtime(
        schema_sessionmaker,
        anthropic=build_fake_anthropic(make_fake_ma_handler(state)),
        settings=Settings(_env_file=None, database={"url": "postgresql+asyncpg://u:p@h/db"}),  # pyright: ignore[reportCallIssue, reportArgumentType]
    )
    out = StringIO()
    console = Console(file=out, width=400)

    def run() -> int:
        try:
            run_cli(command(rt=rt, console=console, **options), console=console)  # type: ignore[arg-type]
        except typer.Exit as end:
            return end.exit_code
        return 0

    ended = await change_during_rename(
        schema_sessionmaker, tenant.id, lambda: asyncio.to_thread(run)
    )

    kept = TenantAccessPolicy(internal_role_ids=(ROLE,), team_room_ids=rooms, agent_rules=ASSISTANT)
    assert await stored_policy(schema_sessionmaker, tenant.id) == (kept, 3), out.getvalue()
    assert (ended, out.getvalue()) == (
        1,
        "✗ The access settings changed since you opened them. Open them again and make your "
        "change there. Nothing was changed.\n",
    )
