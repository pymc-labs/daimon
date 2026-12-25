"""The member list of a chat workspace, and a person's standing against it."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import DiscordMemberFacts, PlatformPrincipal
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_chat_mcp_token, token_jti
from daimon.core.stores import workspace_members as members_store
from daimon.core.stores.mcp_tokens import get_mcp_token, renew_provider_turn_token
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

_NOW = datetime(2026, 5, 1, tzinfo=UTC)


@pytest.mark.parametrize("removal", ["event", "changes"])
async def test_member_removal_revokes_only_live_turn_credentials(
    db_session: AsyncSession, removal: str
) -> None:
    tenant = await make_tenant(db_session, workspace_id="333333333333333333")
    gone = await make_account(db_session, tenant=tenant)
    staying = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="gone", tenant=tenant, account=gone
    )
    await make_platform_principal(
        db_session, platform="discord", external_id="staying", tenant=tenant, account=staying
    )
    await members_store.replace_members(
        db_session,
        tenant_id=tenant.id,
        members={"gone": False, "staying": False},
        workspace_name="Guild",
        now=_NOW,
    )
    provider = await mint_agent_mcp_token(
        db_session,
        account_id=gone.id,
        tenant_id=tenant.id,
        agent_id=gone.id,
        label="turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    _, claude_jti, _ = await mint_chat_mcp_token(
        db_session,
        account_id=gone.id,
        agent_id=gone.id,
        secret=b"s" * 32,
        now=_NOW,
    )
    kept = await mint_agent_mcp_token(
        db_session,
        account_id=staying.id,
        tenant_id=tenant.id,
        agent_id=staying.id,
        label="turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    if removal == "event":
        await members_store.delete_member(
            db_session, tenant_id=tenant.id, platform_user_id="gone", now=_NOW
        )
    else:
        await members_store.apply_changes(
            db_session, tenant_id=tenant.id, changes={"gone": None}, now=_NOW
        )
    provider_row = await get_mcp_token(db_session, jti=token_jti(provider))
    claude_row = await get_mcp_token(db_session, jti=claude_jti)
    kept_row = await get_mcp_token(db_session, jti=token_jti(kept))
    assert provider_row is not None and provider_row.revoked_at == _NOW
    assert claude_row is not None and claude_row.revoked_at == _NOW
    assert kept_row is not None and kept_row.revoked_at is None
    await members_store.upsert_member(
        db_session, tenant_id=tenant.id, platform_user_id="gone", is_admin=False, now=_NOW
    )
    fresh = await mint_agent_mcp_token(
        db_session,
        account_id=gone.id,
        tenant_id=tenant.id,
        agent_id=gone.id,
        label="next turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=900 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    fresh_row = await get_mcp_token(db_session, jti=token_jti(fresh))
    assert fresh_row is not None and fresh_row.revoked_at is None
    assert provider_row.jti != fresh_row.jti


async def test_reload_does_not_revoke_a_member_who_joins_after_its_snapshot(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="late-join")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="joined", tenant=tenant, account=account
    )
    await members_store.upsert_member(
        db_session, tenant_id=tenant.id, platform_user_id="joined", is_admin=False, now=_NOW
    )
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account.id,
        tenant_id=tenant.id,
        agent_id=account.id,
        label="turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    await members_store.replace_members(
        db_session, tenant_id=tenant.id, members={}, workspace_name="Guild", now=_NOW
    )
    row = await get_mcp_token(db_session, jti=token_jti(token))
    assert row is not None and row.revoked_at is None
    await members_store.apply_changes(
        db_session, tenant_id=tenant.id, changes={"joined": False}, now=_NOW
    )
    row = await get_mcp_token(db_session, jti=token_jti(token))
    assert row is not None and row.revoked_at is None


async def test_reload_accepts_more_than_32767_members(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, workspace_id="large-roster")
    await members_store.replace_members(
        db_session,
        tenant_id=tenant.id,
        members={str(user_id): False for user_id in range(32768)},
        workspace_name="Guild",
        now=_NOW,
    )
    assert await members_store.list_member_tenant_ids(
        db_session, platform_user_id="32767", tenant_ids=[tenant.id]
    ) == {tenant.id}
    await members_store.apply_changes(
        db_session,
        tenant_id=tenant.id,
        changes={str(user_id): None for user_id in range(32768)},
        now=_NOW,
    )
    assert not await members_store.list_member_tenant_ids(
        db_session, platform_user_id="32767", tenant_ids=[tenant.id]
    )


async def test_renewal_needs_loaded_member_but_keeps_unknown_and_unattended(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="renewal-standing")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="person", tenant=tenant, account=account
    )
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account.id,
        tenant_id=tenant.id,
        agent_id=account.id,
        label="turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    jti = token_jti(token)
    later = _NOW + timedelta(seconds=30)
    assert await renew_provider_turn_token(
        db_session, jti=jti, now=later, ttl=timedelta(seconds=150)
    )
    await members_store.replace_members(
        db_session, tenant_id=tenant.id, members={}, workspace_name="Guild", now=_NOW
    )
    assert not await renew_provider_turn_token(
        db_session, jti=jti, now=later, ttl=timedelta(seconds=150)
    )
    await members_store.apply_changes(
        db_session, tenant_id=tenant.id, changes={"person": False}, now=_NOW
    )
    assert await renew_provider_turn_token(
        db_session, jti=jti, now=later, ttl=timedelta(seconds=150)
    ), "a join replay after the reload keeps the running turn"
    await members_store.replace_members(
        db_session, tenant_id=tenant.id, members={}, workspace_name="Guild", now=_NOW
    )
    assert await renew_provider_turn_token(
        db_session, jti=jti, now=later, ttl=timedelta(seconds=150), unattended=True
    )
    web_account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="web", external_id="web-only", tenant=tenant, account=web_account
    )
    web_token = await mint_agent_mcp_token(
        db_session,
        account_id=web_account.id,
        tenant_id=tenant.id,
        agent_id=web_account.id,
        label="web turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    assert await renew_provider_turn_token(
        db_session, jti=token_jti(web_token), now=later, ttl=timedelta(seconds=150)
    )
    teams = await make_tenant(db_session, platform="teams", workspace_id="teams-unknown")
    teams_account = await make_account(db_session, tenant=teams)
    await make_platform_principal(
        db_session,
        platform="teams",
        external_id="teams-person",
        tenant=teams,
        account=teams_account,
    )
    teams_token = await mint_agent_mcp_token(
        db_session,
        account_id=teams_account.id,
        tenant_id=teams.id,
        agent_id=teams_account.id,
        label="teams turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    assert await renew_provider_turn_token(
        db_session, jti=token_jti(teams_token), now=later, ttl=timedelta(seconds=150)
    )


async def test_foreign_slack_guest_and_known_discord_bot_have_no_roster_fact(
    db_session: AsyncSession,
) -> None:
    slack = await make_tenant(db_session, platform="slack", workspace_id="foreign-renewal")
    guest = await make_account(db_session, tenant=slack)
    local = await make_account(db_session, tenant=slack)
    principal = await make_platform_principal(
        db_session, platform="slack", external_id="guest", tenant=slack, account=guest
    )
    await db_session.execute(
        update(PlatformPrincipal)
        .where(PlatformPrincipal.id == principal.id)
        .values(foreign_home_id="another-workspace")
    )
    await make_platform_principal(
        db_session, platform="slack", external_id="departed", tenant=slack, account=local
    )
    await members_store.replace_members(
        db_session, tenant_id=slack.id, members={}, workspace_name="Slack", now=_NOW
    )
    for account, allowed in ((guest, True), (local, False)):
        token = await mint_agent_mcp_token(
            db_session,
            account_id=account.id,
            tenant_id=slack.id,
            agent_id=account.id,
            label="turn",
            secret=b"s" * 32,
            now=_NOW,
            ttl_days=2460 / 86400,
            chat_execution=True,
            surface="provider_turn",
        )
        assert (
            await renew_provider_turn_token(
                db_session,
                jti=token_jti(token),
                now=_NOW + timedelta(minutes=20),
                ttl=timedelta(seconds=150),
            )
            is allowed
        )

    discord = await make_tenant(db_session, workspace_id="known-bot-renewal")
    bot = await make_account(db_session, tenant=discord)
    await make_platform_principal(
        db_session, platform="discord", external_id="bot", tenant=discord, account=bot
    )
    await members_store.replace_members(
        db_session, tenant_id=discord.id, members={}, workspace_name="Guild", now=_NOW
    )
    token = await mint_agent_mcp_token(
        db_session,
        account_id=bot.id,
        tenant_id=discord.id,
        agent_id=bot.id,
        label="bot turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    assert not await renew_provider_turn_token(
        db_session,
        jti=token_jti(token),
        now=_NOW + timedelta(minutes=20),
        ttl=timedelta(seconds=150),
    ), "a local principal with no bot fact follows the loaded roster"
    db_session.add(
        DiscordMemberFacts(
            tenant_id=discord.id, user_id="bot", role_ids=[], is_bot=True, timed_out_until=None
        )
    )
    await db_session.flush()
    assert await renew_provider_turn_token(
        db_session,
        jti=token_jti(token),
        now=_NOW + timedelta(minutes=20),
        ttl=timedelta(seconds=150),
    )


@pytest.mark.parametrize("gone", ["oldest", "newest"])
async def test_a_turns_credential_follows_the_id_its_account_stands_by(
    db_session: AsyncSession, gone: str
) -> None:
    """An account with two ids on the platform: standing, renewal and removal all read the oldest."""
    tenant = await make_tenant(db_session, workspace_id="two-ids")
    account = await make_account(db_session, tenant=tenant)
    for name, age in (("newest", 1), ("oldest", 2)):
        principal = await make_platform_principal(
            db_session, platform="discord", external_id=name, tenant=tenant, account=account
        )
        await db_session.execute(
            update(PlatformPrincipal)
            .where(PlatformPrincipal.id == principal.id)
            .values(created_at=_NOW - timedelta(days=age))
        )
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account.id,
        tenant_id=tenant.id,
        agent_id=account.id,
        label="turn",
        secret=b"s" * 32,
        now=_NOW,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    jti = token_jti(token)

    async def reload(*names: str) -> None:
        await members_store.replace_members(
            db_session,
            tenant_id=tenant.id,
            members=dict.fromkeys(names, False),
            workspace_name="Guild",
            now=_NOW,
        )

    async def renewed() -> bool:
        return await renew_provider_turn_token(
            db_session, jti=jti, now=_NOW, ttl=timedelta(seconds=150)
        )

    async def admitted() -> bool:
        key = (tenant.id, account.id)
        return (await members_store.list_chat_standings(db_session, people=[key]))[key].admitted

    stays = gone == "newest"
    await reload("oldest" if stays else "newest")
    assert await admitted() is stays
    assert await renewed() is stays

    await reload("oldest", "newest")
    await members_store.delete_member(
        db_session, tenant_id=tenant.id, platform_user_id=gone, now=_NOW
    )
    assert await admitted() is stays
    row = await get_mcp_token(db_session, jti=jti)
    assert row is not None and (row.revoked_at is None) is stays


async def test_replace_members_swaps_the_whole_list_and_marks_it_loaded(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="111111111111111111")
    await members_store.upsert_member(
        db_session, tenant_id=tenant.id, platform_user_id="gone", is_admin=False, now=_NOW
    )
    assert await members_store.list_synced(db_session, tenant_ids=[tenant.id]) == {}, (
        "an event-only list is not a full one"
    )

    await members_store.replace_members(
        db_session,
        tenant_id=tenant.id,
        members={"a": True, "b": False},
        workspace_name="Guild",
        now=_NOW,
    )

    for user_id, expected in (("a", True), ("b", True), ("gone", False)):
        found = await members_store.list_member_tenant_ids(
            db_session, platform_user_id=user_id, tenant_ids=[tenant.id]
        )
        assert (tenant.id in found) is expected, f"{user_id} membership after the reload"
    assert await members_store.list_synced(db_session, tenant_ids=[tenant.id]) == {
        tenant.id: "Guild"
    }, "the reload marks the list loaded, with the workspace's name"


async def test_standing_follows_join_leave_and_admin_flags(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, workspace_id="222222222222222222")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="u1", tenant=tenant, account=account
    )
    key = (tenant.id, account.id)

    unsynced = (await members_store.list_chat_standings(db_session, people=[key]))[key]
    assert unsynced.admitted and not unsynced.synced, "an unloaded list admits on the sign-in"

    await members_store.replace_members(
        db_session, tenant_id=tenant.id, members={}, workspace_name="G", now=_NOW
    )
    gone = (await members_store.list_chat_standings(db_session, people=[key]))[key]
    assert not gone.admitted, "a loaded list without the account refuses it"

    await members_store.upsert_member(
        db_session, tenant_id=tenant.id, platform_user_id="u1", is_admin=False, now=_NOW
    )
    await members_store.update_admin_flags(
        db_session, tenant_id=tenant.id, flags={"u1": True, "stranger": True}, now=_NOW
    )
    back = (await members_store.list_chat_standings(db_session, people=[key]))[key]
    assert back.admitted and back.is_admin, "a join admits, and a role update sets admin"
    assert not await members_store.list_member_tenant_ids(
        db_session, platform_user_id="stranger", tenant_ids=[tenant.id]
    ), "a flag update never adds a member"

    await members_store.delete_member(
        db_session, tenant_id=tenant.id, platform_user_id="u1", now=_NOW
    )
    left = (await members_store.list_chat_standings(db_session, people=[key]))[key]
    assert not left.admitted, "leaving refuses at once"

    await members_store.clear_members(db_session, tenant_id=tenant.id)
    cleared = (await members_store.list_chat_standings(db_session, people=[key]))[key]
    assert not cleared.synced, "an ended install forgets its list"


async def test_standing_skips_accounts_with_no_chat_account_there(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, workspace_id="333333333333333333")
    web_only = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="web", external_id="p1", tenant=tenant, account=web_only
    )

    standings = await members_store.list_chat_standings(
        db_session, people=[(tenant.id, web_only.id)]
    )

    assert standings == {}, "a web-only person has no chat standing to check"


async def test_clear_platform_lists_forgets_only_that_platforms_lists(
    db_session: AsyncSession,
) -> None:
    """Lists and loaded markers go for the platform; another platform keeps its own."""
    discord_tenant = await make_tenant(db_session, workspace_id="333333333333333333")
    slack_tenant = await make_tenant(db_session, platform="slack", workspace_id="T0333")
    for tenant in (discord_tenant, slack_tenant):
        await members_store.replace_members(
            db_session, tenant_id=tenant.id, members={"u": False}, workspace_name="W", now=_NOW
        )

    await members_store.clear_platform_lists(db_session, platform="discord")

    ids = [discord_tenant.id, slack_tenant.id]
    assert await members_store.list_synced(db_session, tenant_ids=ids) == {slack_tenant.id: "W"}, (
        "only the other platform keeps its loaded marker"
    )
    found = await members_store.list_member_tenant_ids(
        db_session, platform_user_id="u", tenant_ids=ids
    )
    assert found == {slack_tenant.id}, "the cleared platform's members are gone"


async def test_role_ids_are_stored_and_standing_is_read_from_the_current_internal_roles(
    db_session: AsyncSession,
) -> None:
    from daimon.core.member_reloads import MemberState

    tenant = await make_tenant(db_session, workspace_id="333333333333333333")

    async def standing(user: str, internal: tuple[str, ...]) -> bool | None:
        return await members_store.member_is_internal(
            db_session, tenant_id=tenant.id, user_id=user, internal_role_ids=internal
        )

    assert await standing("a", ("r1",)) is None, "not in the mirror"
    await members_store.replace_members(
        db_session,
        tenant_id=tenant.id,
        members={"a": MemberState(False, ("r1",)), "b": MemberState(True, ()), "legacy": True},
        workspace_name="G",
        now=_NOW,
    )
    assert await standing("a", ("r1",)) is True
    assert await standing("a", ("r2",)) is False, "the policy changed, with no reload"
    assert await standing("b", ("r1",)) is False
    assert await standing("legacy", ("r1",)) is None, "a row with no recorded roles says nothing"

    await members_store.upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id="legacy",
        is_admin=False,
        role_ids=("r1",),
        now=_NOW,
    )
    await members_store.apply_changes(
        db_session,
        tenant_id=tenant.id,
        changes={"a": MemberState(False, ("r2",)), "b": False, "c": None},
        now=_NOW,
    )
    await members_store.update_member_states(
        db_session, tenant_id=tenant.id, states={"legacy": MemberState(True, ("r3",))}, now=_NOW
    )
    assert await standing("legacy", ("r3",)) is True
    assert await standing("a", ("r2",)) is True, "a role change event keeps the roles current"
    assert await standing("b", ("r1",)) is False, "a bare flag leaves stored roles alone"


async def test_a_change_that_does_not_say_leaves_the_stored_guest_flag(
    db_session: AsyncSession,
) -> None:
    from daimon.core.member_reloads import MemberState

    tenant = await make_tenant(db_session, workspace_id="344444444444444444")

    async def guest(user: str) -> bool | None:
        return await members_store.member_is_guest(db_session, tenant_id=tenant.id, user_id=user)

    assert await guest("a") is None, "not listed"
    await members_store.replace_members(
        db_session,
        tenant_id=tenant.id,
        members={"a": MemberState(False, is_guest=True), "b": MemberState(False), "c": True},
        workspace_name="W",
        now=_NOW,
    )
    assert [await guest(u) for u in "abc"] == [True, None, None], "a row records what it is told"

    await members_store.apply_changes(
        db_session,
        tenant_id=tenant.id,
        changes={"a": MemberState(True), "b": MemberState(False, is_guest=False), "c": False},
        now=_NOW,
    )
    assert [await guest(u) for u in "abc"] == [True, False, None], (
        "a late write, as the events said"
    )
    await members_store.upsert_member(
        db_session, tenant_id=tenant.id, platform_user_id="a", is_admin=False, now=_NOW,
        is_guest=False,
    )  # fmt: skip
    assert await guest("a") is False, "a join or change that says so"
