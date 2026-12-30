"""Who may run a step only an admin may run: the one rule, answered from the platform now."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.admin_steps import admin_only_step, may_run_admin_step
from daimon.core.stores.accounts import get_account
from daimon.core.stores.daimon_admins import change_grant
from daimon.core.stores.web_people import update_person
from daimon.testing.admin_facts import MEMBER, OWNER, DiscordTeam, make_discord_team
from daimon.testing.factories import make_account, make_tenant, make_web_person
from daimon.testing.sim.network import ProviderNetwork
from daimon.testing.workflows import make_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize(
    ("tool", "admin_only"),
    [
        ("daimon-mcp/replace_away_statuses", True),
        ("daimon-mcp/read_window", False),
        ("other-server/replace_away_statuses", False),
        ("daimon-actions/lead_intake_scan", False),
        ("daimon-actions/no_such_action", False),
    ],
)
def test_only_the_steps_declared_admin_only_are_admin_only(tool: str, admin_only: bool) -> None:
    assert admin_only_step(tool) is admin_only, tool


async def _team(
    sessions: async_sessionmaker[AsyncSession],
) -> tuple[DiscordTeam, uuid.UUID, uuid.UUID]:
    """The team, a stranger's account in its workspace and an account in another one."""
    async with sessions.begin() as session:
        team = await make_discord_team(session)
        stranger = await make_account(session, tenant=team.tenant)
        elsewhere = await make_account(session, tenant=await make_tenant(session))
    return team, stranger.id, elsewhere.id


async def test_an_admin_is_allowed_a_member_refused_and_a_platform_that_cannot_answer_is_unknown(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    team, stranger, elsewhere = await _team(committing_sessionmaker)
    settings = make_settings()

    async def answer(account: uuid.UUID, tenant: uuid.UUID | None = None) -> str:
        return await may_run_admin_step(
            committing_sessionmaker,
            settings,
            tenant_id=tenant or team.tenant.id,
            account_id=account,
        )

    with ProviderNetwork({team.discord.host: team.discord}).installed():
        assert await answer(team.owner.account_id) == "allowed", "the guild's owner is an admin"
        assert await answer(team.member.account_id) == "refused", "a member is not"
        async with committing_sessionmaker.begin() as session:
            await change_grant(
                session,
                tenant_id=team.tenant.id,
                platform="discord",
                subject_kind="user",
                subject_id=MEMBER,
                actor_user_id=OWNER,
                is_platform_admin=True,
            )
        assert await answer(team.member.account_id) == "allowed", "a Daimon admin grant counts"
        async with committing_sessionmaker.begin() as session:
            await change_grant(
                session,
                tenant_id=team.tenant.id,
                platform="discord",
                subject_kind="user",
                subject_id=MEMBER,
                actor_user_id=OWNER,
                is_platform_admin=True,
                revoke=True,
            )
        assert await answer(team.member.account_id) == "refused", "until it is revoked"
        assert await answer(stranger) == "refused", "an account with no chat user is not"
        assert await answer(elsewhere, team.tenant.id) == "refused", "nor is another workspace's"
        assert await answer(uuid.uuid4()) == "refused", "nor is an account that is gone"
        team.discord.down = True
        assert await answer(team.owner.account_id) == "unknown", (
            "an admin whom the platform cannot vouch for is not told apart from a refusal"
        )
        team.discord.down = False
        async with committing_sessionmaker.begin() as session:
            account = await get_account(session, team.owner.account_id)
            person = await make_web_person(session, tenant=team.tenant, account=account)
            await update_person(session, person_id=person.id, status="suspended")
        assert await answer(team.owner.account_id) == "refused", (
            "nor is one suspended in Daimon, whatever the platform still says"
        )
