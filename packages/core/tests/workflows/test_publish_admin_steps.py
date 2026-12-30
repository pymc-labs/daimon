"""Publishing a workflow with a step only an admin may run: the publisher's standing now, from
the chat platform, decides; a platform that cannot answer is a warning, as for other unknowns."""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any

import pytest
from daimon.core.config import McpSettings
from daimon.core.workflows import service
from daimon.core.workflows.access import Who
from daimon.core.workflows.service import Env, Invalid
from daimon.core.workflows.validate import Validation
from daimon.testing.admin_facts import DiscordTeam, make_discord_team
from daimon.testing.sim.network import ProviderNetwork
from daimon.testing.workflows import NOW, make_world
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

LIST = "daimon-actions/company_emails"
SAVE = "daimon-mcp/replace_away_statuses"
READ = "daimon-mcp/read_window"
ARGS = {"source": "cal", "statuses": []}
ADMIN = ("admin_only_step", "admin_unverified")


async def _drafted(
    db_session: AsyncSession, tool: str, who: str | None, *, shared: bool = False
) -> tuple[DiscordTeam, Env, uuid.UUID, dict[str, Any]]:
    """A workflow with the step as `who`, a person of the team who edits it (None: its owner),
    sees it, and its spec with a change that makes it theirs to publish."""
    team = await make_discord_team(db_session)
    step: dict[str, Any] = {"kind": "action", "tool": tool, "args": ARGS if tool == SAVE else {}}
    nodes = {"a": step | {"next": "f"}, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "a", tenant=team.tenant)
    account = world.owner if who is None else getattr(team, who).account_id
    if who is not None:
        await world.add_editor(account)  # this shares it too
    elif shared:
        await world.share()
    mcp = McpSettings(jwt_secret=SecretStr("a" * 32), public_url=HttpUrl("https://x.example/mcp"))
    settings = world.settings.model_copy(update={"mcp": mcp})
    env = Env(world.sm, settings, Who(world.tenant_id, account), NOW)
    spec = (await service.get_draft(env, world.workflow_id)).spec
    spec["triggers"] = [{"id": "go", "kind": "manual"}]
    return team, env, world.workflow_id, spec


async def _publish(
    db_session: AsyncSession,
    tool: str,
    who: str | None,
    *,
    shared: bool = False,
    down: bool = False,
) -> Validation:
    """What an editor's check says when `who` would publish it (`_drafted`)."""
    team, env, workflow_id, spec = await _drafted(db_session, tool, who, shared=shared)
    team.discord.down = down
    with ProviderNetwork({team.discord.host: team.discord}).installed():
        return await service.validate(env, workflow_id, spec)


def _found(result: Validation, codes: tuple[str, ...] = ADMIN) -> dict[str, str | None]:
    problems = [*result.errors, *result.warnings]
    return {f"{p.severity}:{p.code}": p.node for p in problems if p.code in codes}


@pytest.mark.parametrize("tool", [LIST, SAVE])
async def test_an_admin_publishes_an_admin_only_step(db_session: AsyncSession, tool: str) -> None:
    assert _found(await _publish(db_session, tool, "owner")) == {}


@pytest.mark.parametrize("tool", [LIST, SAVE])
async def test_a_member_is_refused_on_the_admin_only_step_in_plain_words(
    db_session: AsyncSession, tool: str
) -> None:
    result = await _publish(db_session, tool, "member")
    assert _found(result) == {"error:admin_only_step": "a"}, result
    [message] = [p.message for p in result.errors if p.code == "admin_only_step"]
    assert message.startswith("Step a: only an admin can use ") and "not one" in message
    assert "daimon" not in message.lower(), "no tool names"


async def test_a_member_cannot_publish_the_admin_only_step(db_session: AsyncSession) -> None:
    team, env, workflow_id, spec = await _drafted(db_session, SAVE, "member")
    with ProviderNetwork({team.discord.host: team.discord}).installed():
        revision = (await service.get_draft(env, workflow_id)).revision
        await service.save_draft(env, workflow_id, base_revision=revision, spec=spec)
        with pytest.raises(Invalid, match="only an admin can use"):
            await service.publish(env, workflow_id, "Ship")


async def test_a_platform_that_cannot_answer_is_a_warning_and_each_run_asks_again(
    db_session: AsyncSession,
) -> None:
    result = await _publish(db_session, LIST, "owner", down=True)
    assert _found(result) == {"warning:admin_unverified": "a"}, result


async def test_showing_a_draft_asks_the_platform_nothing_and_publish_asks_it_once(
    db_session: AsyncSession,
) -> None:
    """The platform may be slow: who opens the page doesn't wait for it, and publish asks
    before it locks the workflow, not again after."""
    team, env, workflow_id, spec = await _drafted(db_session, LIST, "owner")
    viewer = replace(env, who=Who(env.who.tenant_id, team.member.account_id))

    def asked() -> int:
        return len(team.discord.requests("GET", ".*/members/[0-9]+"))

    with ProviderNetwork({team.discord.host: team.discord}).installed():
        revision = (await service.get_draft(env, workflow_id)).revision
        await service.save_draft(env, workflow_id, base_revision=revision, spec=spec)
        await service.get_draft(env, workflow_id)
        await service.context(env, workflow_id, None)
        await service.validate(viewer, workflow_id, spec)
        assert asked() == 0, "the draft view, Ask Daimon and a viewer's check"
        await service.publish(env, workflow_id, "Ship")
        assert asked() == 1


async def test_a_step_anyone_may_run_is_not_asked_about_the_publisher(
    db_session: AsyncSession,
) -> None:
    assert _found(await _publish(db_session, READ, "member")) == {}


@pytest.mark.parametrize(("shared", "warned"), [(False, False), (True, True)])
async def test_a_workflow_others_can_open_warns_that_they_see_the_listed_emails(
    db_session: AsyncSession, shared: bool, warned: bool
) -> None:
    result = await _publish(db_session, LIST, None, shared=shared)
    seen = _found(result, ("data_shown",))
    assert seen == ({"warning:data_shown": "a"} if warned else {}), result
    if warned:
        [message] = [p.message for p in result.warnings if p.code == "data_shown"]
        assert message.startswith("Everyone who can open this workflow can see the work emails")
