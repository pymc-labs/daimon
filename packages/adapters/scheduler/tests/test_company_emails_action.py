"""The `company_emails` Daimon action through the real executor: an admin's run lists the
team's linked work emails, any other run is told why and lists nothing."""

from __future__ import annotations

from typing import Any, cast

from daimon.adapters.scheduler.daimon_actions import DaimonActionsClient, daimon_action_handlers
from daimon.core._models import AccountExternalId
from daimon.core.admin_steps import NOT_ADMIN, UNCHECKED
from daimon.core.company_emails import NOBODY_LINKED, company_email_handlers
from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, daimon_action
from daimon.core.stores import external_ids
from daimon.core.workflows import engine
from daimon.testing.admin_facts import OWNER, DiscordTeam, make_discord_team
from daimon.testing.sim.network import ProviderNetwork
from daimon.testing.workflows import World, make_world
from sqlalchemy.ext.asyncio import AsyncSession

from .test_daimon_actions import NoServers, _outcome  # pyright: ignore[reportPrivateUsage]

TOOL = f"{DAIMON_ACTIONS_SERVER}/company_emails"
NODES: dict[str, Any] = {
    "a": {"kind": "action", "tool": TOOL, "args": {}, "next": "f"},
    "f": {"kind": "finish"},
}


def test_the_action_reads_trusted_data_and_is_for_admins_only() -> None:
    action = daimon_action(DAIMON_ACTIONS_SERVER, "company_emails")
    assert action is not None
    assert (action.effect, action.trusted_output, action.admin_only) == ("read", True, True)
    assert action.title == "List the team's work emails"


def test_the_scheduler_runs_every_listed_action_and_company_emails_needs_no_keys() -> None:
    from anthropic import AsyncAnthropic
    from cryptography.fernet import Fernet, MultiFernet
    from daimon.core.config import Settings
    from daimon.core.daimon_actions import DAIMON_ACTIONS
    from daimon.core.ma_resolver import ResolverCache
    from daimon.testing.workflows import make_settings

    settings: Settings = make_settings()
    client = AsyncAnthropic(api_key="test")
    sessions = cast(Any, None)  # handlers hold it and read nothing until they run
    keyless = daimon_action_handlers(sessions, settings, None, client, ResolverCache())
    keyed = daimon_action_handlers(
        sessions, settings, MultiFernet([Fernet(Fernet.generate_key())]), client, ResolverCache()
    )
    assert set(keyless) == {"company_emails"}, "lead intake needs the deployment's keys"
    assert set(keyed) == set(DAIMON_ACTIONS), "every listed action has a handler"


async def _world(db_session: AsyncSession, *, linked: bool = True) -> tuple[World, DiscordTeam]:
    team = await make_discord_team(db_session)
    if linked:
        db_session.add(
            AccountExternalId(
                tenant_id=team.tenant.id,
                account_id=team.owner.account_id,
                kind=external_ids.EMAIL,
                value="owner@example.com",
                how=external_ids.IMPORTED,
                platform="discord",
                platform_user_id=OWNER,
            )
        )
        await external_ids.hold(
            db_session,
            tenant_id=team.tenant.id,
            platform="discord",
            platform_user_id="333333333333333333",
            tie=external_ids.ExternalId(external_ids.EMAIL, "later@example.com", "imported"),
        )
    world = await make_world(db_session, NODES, "a", tenant=team.tenant)
    await world.grant_all()
    return world, team


def _client(world: World) -> DaimonActionsClient:
    return DaimonActionsClient(NoServers(), company_email_handlers(world.sm, world.settings))


async def test_an_admins_run_lists_the_linked_emails(db_session: AsyncSession) -> None:
    world, team = await _world(db_session)
    with ProviderNetwork({team.discord.host: team.discord}).installed():
        await world.made_by(team.owner.account_id)  # a run acts as its maker
        outcome, _ = await _outcome(world, _client(world))
    assert isinstance(outcome, engine.Succeeded), outcome
    assert outcome.output == {
        "sent": True,
        "result": {
            "people": {"later@example.com": "333333333333333333", "owner@example.com": OWNER}
        },
    }


async def test_a_members_run_and_a_run_that_cannot_be_checked_list_nothing(
    db_session: AsyncSession,
) -> None:
    world, team = await _world(db_session)
    with ProviderNetwork({team.discord.host: team.discord}).installed():
        await world.made_by(team.member.account_id)  # a run acts as its maker
        refused, _ = await _outcome(world, _client(world))
        team.discord.down = True
        await world.made_by(team.owner.account_id)  # a run acts as its maker
        unknown, _ = await _outcome(world, _client(world))
    assert isinstance(refused, engine.Failed) and refused.error_class == "fatal", refused
    assert NOT_ADMIN in refused.message
    assert isinstance(unknown, engine.Failed) and unknown.error_class == "retryable", unknown
    assert UNCHECKED in unknown.message


async def test_a_team_with_no_linked_email_fails_the_step_saying_so(
    db_session: AsyncSession,
) -> None:
    world, team = await _world(db_session, linked=False)
    with ProviderNetwork({team.discord.host: team.discord}).installed():
        await world.made_by(team.owner.account_id)  # a run acts as its maker
        outcome, _ = await _outcome(world, _client(world))
    assert isinstance(outcome, engine.Failed) and outcome.error_class == "fatal", outcome
    assert NOBODY_LINKED in outcome.message
