"""Executable record: where a self-hosted agent's skills are written, and what still is not.

A skill, a channel skill or a new version goes to Daimon's own catalog (`neutral_skill_versions`),
never to a provider. Every way to add a skill to an agent ends in `add_agent_skill`, which routes a
self-hosted agent to `skills.selfhosted`; every way to add one to a channel ends in
`add_skill_to_channel`. A new caller of either is a new path: decide it here. The server skills
library and the display listings stay Anthropic-only. Change this record with the behaviour.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from daimon.core import channel_skills
from daimon.core.anthropic_guard import without_anthropic
from daimon.core.mux_backend import resource_scope
from daimon.core.skills.add import add_agent_skill
from daimon.core.skills.ingest import bundle_from_files
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.db import (  # noqa: F401
    db_clean,
    db_engine,
    db_schema,
)
from daimon.testing.db import (
    db_session_factory as db_session_factory,
)
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PACKAGES = Path(channel_skills.__file__).parents[3]

#: Modules that add a skill to an agent: all through `add_agent_skill`.
AGENT_SKILL_PATHS = {
    "adapters/cli/daimon/adapters/cli/commands/skills.py",
    "adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py",
    "adapters/mcp/daimon/adapters/mcp/tools/skill_uploads.py",
    "adapters/slack/daimon/adapters/slack/agent_setup/add_skill.py",
    "adapters/teams/daimon/adapters/teams/add_skill.py",
    "core/daimon/core/agent_convert.py",
    "core/daimon/core/agent_fork.py",
    "core/daimon/core/agent_skill_files.py",
    "testing/daimon/testing/admin_resources.py",
}
#: Modules that add a skill to a channel: all through `add_skill_to_channel`.
CHANNEL_SKILL_PATHS = {
    "adapters/cli/daimon/adapters/cli/commands/channels.py",
    "adapters/discord/daimon/adapters/discord/agent_setup/channel_skills_view.py",
    "adapters/mcp/daimon/adapters/mcp/tools/channel_skills.py",
    "adapters/slack/daimon/adapters/slack/agent_setup/channel_skills.py",
    "adapters/teams/daimon/adapters/teams/channel_settings.py",
    "core/daimon/core/channel_settings.py",
    "testing/daimon/testing/admin_resources.py",
}


def callers(name: str) -> set[str]:
    found: set[str] = set()
    for path in PACKAGES.glob("*/**/*.py"):
        relative = path.relative_to(PACKAGES)
        if "tests" in relative.parts or relative.parts[0] == "alembic":
            continue
        tree = ast.parse(path.read_text())
        if any(
            isinstance(node, ast.Call)
            and getattr(node.func, "id", getattr(node.func, "attr", None)) == name
            for node in ast.walk(tree)
        ):
            found.add(relative.as_posix())
    return found


@pytest.mark.parametrize(
    ("name", "expected", "definer"),
    [
        ("add_agent_skill", AGENT_SKILL_PATHS, "core/daimon/core/skills/add.py"),
        ("add_skill_to_channel", CHANNEL_SKILL_PATHS, "core/daimon/core/channel_skills.py"),
    ],
)
def test_every_add_path_is_a_recorded_one(name: str, expected: set[str], definer: str) -> None:
    assert callers(name) - {definer} == expected


async def test_an_agent_skill_is_added_without_any_anthropic_call(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = resource_scope(tenant_id=str(tenant.id), account_id=str(account.id))
    record = await SelfHostedAgents(db_session_factory).create(
        scope,
        AgentSpec(name="helper", model=ModelRef(provider="selfhosted", id="gpt-6-luna")),
        key="create",
    )

    class NoAnthropic:
        def __getattribute__(self, name: str) -> object:
            raise AssertionError(f"selfhosted skill add accessed Anthropic.{name}")

    async def allow(_facts: object) -> None:
        return None

    with without_anthropic():
        added = await add_agent_skill(
            NoAnthropic(),  # type: ignore[arg-type]
            db_session_factory,
            tenant_id=tenant.id,
            agent=ma_agent(id=record.ref.id, name="helper"),
            agent_name="helper",
            bundle=bundle_from_files(
                {"SKILL.md": b"---\nname: notes\ndescription: Notes.\n---\nTake notes."}
            ),
            origin="test",
            added_by_account_id=account.id,
            recheck=allow,  # type: ignore[arg-type]
        )

    assert added.action == "created" and added.skill_id.startswith("sh_skill_")
