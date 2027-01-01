"""Integration tests for `daimon.core.privacy.collect_purge_preview`.

Mirrors `tests/test_purge.py`: factories build account + principals + routines,
real Postgres via the per-test schema fixture. The critical drift-guard test
`test_collect_purge_preview_matches_purge_account_coverage_field_for_field`
fails CI if `PurgeReport` grows a category that `PurgePreview` does not mirror
(right-to-erasure undercount).
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core import privacy as privacy_module
from daimon.core._models import (
    Account,
    AccountGitHubLink,
    Base,
    CliPrincipal,
    GitHubIssuedToken,
    GitHubUserLink,
    LeadMailboxMessageRecord,
    LeadNamedHold,
    MessageFeedback,
    PlatformPrincipal,
    Routine,
    Tenant,
    UserConfig,
)
from daimon.core.channel_environments import (
    build_limited_channels_confirm,
    build_limited_network_confirm,
)
from daimon.core.config import DoorServer
from daimon.core.credential_requests import mint_request_token
from daimon.core.erasure import ERASABLE
from daimon.core.errors import StoreError
from daimon.core.privacy import (
    DELETE_PAUSED,
    HELD_LABELS,
    MONITORED_LINE,
    NOT_LISTED,
    PurgePreview,
    PurgePreviewRow,
    account_other_providers,
    account_tenants,
    cascade_lines,
    collect_purge_preview,
    delete_scope_lines,
    deletion_scope,
    held_lines,
    place_names,
    privacy_lines,
    summary_line,
)
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.purge import PurgeReport, purge_account
from daimon.core.stores import accounts, erasure_capture, erasure_work
from daimon.core.stores import connector_tokens as connector_tokens_store
from daimon.core.stores import credential_requests as credential_requests_store
from daimon.core.stores import github_connect as github_connect_store
from daimon.core.stores import github_issued_tokens as github_issued_tokens_store
from daimon.core.stores import message_feedback as message_feedback_store
from daimon.core.stores import microsoft_user_tokens as microsoft_tokens_store
from daimon.core.stores import routines as routines_store
from daimon.core.stores import slack_turn_contexts as slack_turn_contexts_store
from daimon.core.stores import slack_user_tokens as slack_user_tokens_store
from daimon.core.stores import workflows as workflows_store
from daimon.testing.factories import (
    link_principals,
    make_account,
    make_cli_principal,
    make_platform_principal,
    make_tenant,
    make_wizard_session,
)
from sqlalchemy import Uuid, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


def test_plain_privacy_summary_plural_and_pause_spacing() -> None:
    empty = PurgePreviewRow(count=0, example=None)
    values = {name: empty for name in PurgePreview.model_fields}
    values.update(
        linked_principals=PurgePreviewRow(count=1, example="user:maria"),
        routines=PurgePreviewRow(count=2, example="123"),
        user_configs=PurgePreviewRow(count=1, example=None),
    )
    preview = PurgePreview(**values)
    assert summary_line(preview) == "1 linked account, 2 routines, saved settings"
    assert (
        summary_line(preview.model_copy(update={"watches": PurgePreviewRow(count=2, example=None)}))
        == "1 linked account, 2 routines, 2 page watches, saved settings"
    )
    changes = {"company_data_changes": PurgePreviewRow(count=2, example=None)}
    assert "2 company data changes from your app" in summary_line(
        preview.model_copy(update=changes)
    )
    permissions = {"file_grants": PurgePreviewRow(count=2, example=None)}
    assert "2 permissions to edit a file" in summary_line(preview.model_copy(update=permissions))
    assert summary_line(PurgePreview(**{name: empty for name in values})) == "nothing listed here"
    assert DELETE_PAUSED == (
        "Deleting your account is paused during the event.\n\n"
        "Ask the team running Daimon if you need it deleted now."
    )


def test_monitored_people_are_told_on_the_privacy_panel() -> None:
    """The panel says admins can read monitored conversations, and counts what they hold."""
    assert MONITORED_LINE not in privacy_lines("Daimon")
    assert privacy_lines("Daimon", monitored=True)[-1] == MONITORED_LINE
    empty = PurgePreviewRow(count=0, example=None)
    preview = PurgePreview(**{name: empty for name in PurgePreview.model_fields})
    for count, words in ((1, "1 record admins can read"), (3, "3 records admins can read")):
        row = PurgePreviewRow(count=count, example=None)
        assert summary_line(preview.model_copy(update={"monitored_events": row})) == words


def test_every_erased_category_has_words_or_a_reason_to_be_left_out() -> None:
    listed, left_out = set(HELD_LABELS), set(NOT_LISTED)
    assert not listed & left_out, f"both listed and left out: {sorted(listed & left_out)}"
    missing = set(PurgePreview.model_fields) - listed - left_out
    assert not missing, f"add to HELD_LABELS, or to NOT_LISTED with a reason: {sorted(missing)}"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("name", sorted({*HELD_LABELS, "account"}))
def test_cascade_lines_when_only_one_category_is_held_then_names_it(
    platform: str, name: str
) -> None:
    empty = PurgePreviewRow(count=0, example=None)
    preview = PurgePreview(**{field: empty for field in PurgePreview.model_fields})
    held = preview.model_copy(update={name: PurgePreviewRow(count=2, example="x")})
    lines = cascade_lines(held, platform=platform)
    assert len(lines) == 1, f"{platform} delete confirmation hides {name}: {lines}"
    if name in HELD_LABELS:
        assert held_lines(held), f"the held-data list hides {name}"


def test_restricted_network_confirm_names_selected_channel_and_spaced_action() -> None:
    assert build_limited_network_confirm(
        environment_name="Acme", panel=True, channel="#analytics"
    ) == (
        "Nothing changed. This channel or one of its threads limits who can read it, and "
        "the Acme environment "
        "could let its content out.\n\n"
        "Ask me in chat to make this change for #analytics, then confirm when I ask."
    )
    assert build_limited_network_confirm(
        environment_name=None, panel=True, channel="#analytics"
    ).endswith(
        "Ask me in chat to use the default environment for #analytics, then confirm when I ask."
    )
    assert build_limited_channels_confirm(environment_name=None) == (
        "Nothing changed. Some channels or their threads limit who can read them, and "
        "the default environment "
        "could let their content out."
    )


def test_places_that_look_alike_or_have_no_name_get_a_reference() -> None:
    acme, lookalike, beta, blank = (uuid.UUID(int=n << 96) for n in range(1, 5))
    names = {acme: "Acme", lookalike: " ACME\u200b ", beta: "Beta", blank: "\u200b"}
    assert place_names(names, unnamed="Unnamed server") == {
        acme: "Acme #00000001",
        lookalike: "ACME\u200b #00000002",
        beta: "Beta",
        blank: "Unnamed server #00000004",
    }
    assert place_names({blank: ""}) == {blank: "#00000004"}


async def test_account_tenants_are_every_workspace_a_purge_reaches(
    db_session: AsyncSession,
) -> None:
    home, other = await make_tenant(db_session), await make_tenant(db_session)
    account = await make_account(db_session, tenant=home)
    await make_platform_principal(
        db_session, platform="discord", external_id="1", tenant=other, account=account
    )
    assert await account_tenants(db_session, account.id) == {home.id, other.id}
    assert await account_tenants(db_session, uuid.uuid4()) == frozenset()


async def test_account_purge_deletes_github_user_after_last_link(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    first = await make_account(db_session, tenant=tenant)
    second = await make_account(db_session, tenant=tenant)
    db_session.add(
        GitHubUserLink(
            github_user_id=101,
            login="example",
            encrypted_access_token=b"ciphertext",
            access_expires_at=datetime.now(UTC) + timedelta(hours=1),
            status="active",
            token_generation=1,
            link_generation=1,
        )
    )
    await db_session.flush()
    for account in (first, second):
        db_session.add(
            AccountGitHubLink(
                account_id=account.id,
                github_user_id=101,
                platform="discord",
                platform_user_id=str(account.id),
                verified_via="discord_oauth",
            )
        )
    token_ids: list[uuid.UUID] = []
    for account in (first, second):
        token = await github_issued_tokens_store.create_pending(
            db_session,
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            session_id="privacy-test",
            installation_id=77,
            repo_ids=[101],
            permissions={"contents": "read"},
            grant_versions={"grant:101": 1, "authorization:101": 1},
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            requester_account_id=account.id,
            github_user_id=101,
            link_generation=1,
        )
        token_ids.append(token.token_id)
    await db_session.commit()

    first_preview = await collect_purge_preview(sm=db_session_factory, account_id=first.id)
    assert first_preview.github_user_links.count == 0
    first_report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=first.id
    )
    assert first_report.db.github_user_links == 0
    async with db_session_factory() as session:
        first_token = await session.get(GitHubIssuedToken, token_ids[0])
        second_token = await session.get(GitHubIssuedToken, token_ids[1])
        assert first_token is not None
        assert first_token.requester_account_id is None and first_token.github_user_id is None
        assert second_token is not None
        assert second_token.requester_account_id == second.id and second_token.github_user_id == 101

    second_preview = await collect_purge_preview(sm=db_session_factory, account_id=second.id)
    assert second_preview.github_user_links.count == 1
    second_report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=second.id
    )
    assert second_report.db.github_user_links == 1
    async with db_session_factory() as session:
        assert await session.get(GitHubUserLink, 101) is None


async def test_privacy_copy_names_a_provider_only_where_it_is_configured(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    account = await make_account(db_session, tenant=await make_tenant(db_session))
    await db_session.commit()

    for env in DEFAULT_KEY_ENV.values():
        monkeypatch.delenv(env, raising=False)
    assert await account_other_providers(db_session_factory, account_id=account.id) == ()
    for env in DEFAULT_KEY_ENV.values():
        monkeypatch.setenv(env, "test-key")
    chosen = await account_other_providers(db_session_factory, account_id=account.id)

    assert chosen == ("openai", "gemini")
    stored = " ".join(privacy_lines("daimon", chosen))
    assert "OpenAI" in stored and "Gemini" in stored
    removed = " ".join(delete_scope_lines("daimon", chosen))
    assert "retention period" in removed, "Gemini keeps stored conversations"
    assert "OpenAI" not in " ".join(privacy_lines("daimon") + delete_scope_lines("daimon"))


async def test_collect_purge_preview_returns_zero_counts_when_account_has_no_data(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    assert preview.linked_principals.count == 0, "no principals seeded"
    assert preview.linked_principals.example is None, "example must be None when count==0"
    assert preview.principal_links.count == 0, "no links seeded"
    assert preview.principal_links.example is None
    assert preview.routines.count == 0, "no routines seeded"
    assert preview.routines.example is None
    assert preview.user_configs.count == 0, "no user_config seeded"
    assert preview.user_configs.example is None
    assert preview.account.count == 1, "account row exists -> account.count == 1"
    assert preview.account.example is None
    assert preview.user_skills.count == 0, "no user_skills seeded"
    assert preview.user_skills.example is None, "example must be None when count==0"
    assert preview.github_connect_requests.count == 0


async def test_collect_purge_preview_account_count_is_zero_when_account_does_not_exist(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    preview = await collect_purge_preview(sm=db_session_factory, account_id=uuid.uuid4())

    assert preview.account.count == 0, "no account row -> account.count == 0"
    assert preview.linked_principals.count == 0
    assert preview.principal_links.count == 0
    assert preview.routines.count == 0
    assert preview.user_configs.count == 0


async def test_collect_purge_preview_counts_linked_principals_under_account(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="1234",
        tenant=tenant,
        account=account,
    )
    await make_cli_principal(db_session, os_user="alice", tenant=tenant, account=account)
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    assert preview.linked_principals.count == 2, "one platform + one cli principal == 2"


async def test_collect_purge_preview_lists_principals_as_example_when_account_has_multiple_links(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="1234",
        tenant=tenant,
        account=account,
    )
    await make_cli_principal(db_session, os_user="alice", tenant=tenant, account=account)
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    assert preview.linked_principals.example == "1234, CLI:os_user=alice", (
        "example must enumerate platform principals first, then CLI principals, comma-joined"
    )


async def test_collect_purge_preview_linked_principals_example_names_no_chat_platform(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="42",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    assert preview.linked_principals.example == "42", (
        "the panel must not name a chat platform: it may be another one than the viewer's"
    )


async def test_collect_purge_preview_counts_routines_for_platform_principal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-r",
        tenant=tenant,
        account=account,
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-r",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m1",
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-r",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m2",
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    assert preview.routines.count == 2, "both routines under the principal must be counted"
    assert preview.routines.example is not None, "example must be populated when count > 0"


async def test_collect_purge_preview_counts_routines_across_multiple_platform_principals(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-a",
        tenant=tenant,
        account=account,
    )
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-b",
        tenant=tenant,
        account=account,
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-a",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="ma",
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-b",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="mb",
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    assert preview.routines.count == 2, "routines under each platform principal must be summed"


async def test_collect_purge_preview_returns_pure_read_does_not_mutate_db(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-pure",
        tenant=tenant,
        account=account,
    )
    cli = await make_cli_principal(db_session, os_user="cli-pure", tenant=tenant, account=account)
    await link_principals(db_session, cli=cli, platform=pp)
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-pure",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m",
    )
    db_session.add(UserConfig(account_id=account.id, agent_name="a", environment_name="e"))
    await db_session.flush()
    await db_session.commit()

    accounts_before = (
        await db_session.execute(select(func.count()).select_from(Account))
    ).scalar_one()
    pp_before = (
        await db_session.execute(select(func.count()).select_from(PlatformPrincipal))
    ).scalar_one()
    cli_before = (
        await db_session.execute(select(func.count()).select_from(CliPrincipal))
    ).scalar_one()
    routines_before = (
        await db_session.execute(select(func.count()).select_from(Routine))
    ).scalar_one()

    await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    accounts_after = (
        await db_session.execute(select(func.count()).select_from(Account))
    ).scalar_one()
    pp_after = (
        await db_session.execute(select(func.count()).select_from(PlatformPrincipal))
    ).scalar_one()
    cli_after = (
        await db_session.execute(select(func.count()).select_from(CliPrincipal))
    ).scalar_one()
    routines_after = (
        await db_session.execute(select(func.count()).select_from(Routine))
    ).scalar_one()

    assert accounts_before == accounts_after, "collect_purge_preview must not touch accounts"
    assert pp_before == pp_after, "collect_purge_preview must not touch platform_principals"
    assert cli_before == cli_after, "collect_purge_preview must not touch cli_principals"
    assert routines_before == routines_after, "collect_purge_preview must not touch routines"


async def test_collect_purge_preview_counts_slack_user_tokens_and_turn_contexts(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Preview counts slack_user_tokens (Slack principal) + slack_turn_contexts
    (account-scoped) and agrees with purge_account's actual deletion counts."""
    from datetime import UTC, datetime

    tenant = await make_tenant(db_session, platform="slack", workspace_id="PV_SLACK_01")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_PV_TARGET",
        tenant=tenant,
        account=account,
    )
    await slack_user_tokens_store.upsert_slack_user_token(
        db_session,
        team_id="PV_SLACK_01",
        slack_user_id="U_PV_TARGET",
        encrypted_token=b"tok",
        scopes="identity.basic",
    )
    await slack_turn_contexts_store.create_slack_turn_context(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        channel_id="C1",
        thread_ts="1.1",
        started_at=datetime.now(tz=UTC),
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert preview.slack_user_tokens.count == 1, "must count the Slack principal's token row"
    assert preview.slack_user_tokens.count == report.db.slack_user_tokens, (
        "preview and purge must agree on slack_user_tokens"
    )
    assert preview.slack_turn_contexts.count == 1, "must count the account's turn-context row"
    assert preview.slack_turn_contexts.count == report.db.slack_turn_contexts, (
        "preview and purge must agree on slack_turn_contexts"
    )


async def test_preview_and_purge_agree_on_microsoft_user_tokens(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from datetime import UTC, datetime

    tenant = await make_tenant(db_session, platform="teams", workspace_id="PV_TEAMS_MS")
    account = await make_account(db_session, tenant=tenant)
    oid = "00000000-0000-0000-0000-00000000c0de"
    await make_platform_principal(
        db_session, platform="teams", external_id=oid, tenant=tenant, account=account
    )
    await microsoft_tokens_store.upsert_microsoft_user_token(
        db_session,
        tenant_id=tenant.id,
        user_id=oid,
        encrypted_refresh_token=b"ct",
        scopes="User.Read",
        now=datetime.now(tz=UTC),
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.microsoft_user_tokens.count == 1, "must count the Teams person's connection"
    assert "1 saved Microsoft account" in summary_line(preview), "the privacy card must list it"
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )
    assert report.db.microsoft_user_tokens == 1, "purge must delete the connection it previewed"
    async with db_session_factory() as session:
        left = await microsoft_tokens_store.count_microsoft_user_tokens(
            session, tenant_id=tenant.id, user_id=oid
        )
    assert left == 0, "no refresh token may survive the purge"


async def test_preview_and_purge_agree_on_connector_tokens(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    for owner in (account.id, None):
        await connector_tokens_store.upsert_connector_token(
            db_session,
            tenant_id=tenant.id,
            account_id=owner,
            agent_id=uuid.uuid4(),
            server_url="https://mcp.example.com/mcp",
            access_token_encrypted=b"at",
            refresh_token_encrypted=b"rt",
            token_endpoint="https://auth.example.com/token",
            client_id="client",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=None,
            refresh_owner="daimon",
            now=datetime.now(tz=UTC),
        )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.connector_tokens.count == 1, "must count only the person's own sign-in"
    assert "1 saved connector sign-in" in summary_line(preview), "the privacy card must list it"
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )
    assert report.db.connector_tokens == 1, "purge must delete the sign-in it previewed"
    async with db_session_factory() as session:
        left = await connector_tokens_store.count_connector_tokens_for_account(
            session, account_id=account.id
        )
    assert left == 0, "no connector token may survive the purge"


async def test_preview_and_purge_agree_on_workflows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    spec = {"schema": "daimon.workflow/v1", "name": "Mine", "start": "a", "nodes": {}}
    await workflows_store.create_workflow(
        db_session, tenant_id=tenant.id, owner_account_id=account.id, name="Mine", spec=spec
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.workflows.count == 1, "the person's private workflow is counted"
    assert "1 workflow record" in summary_line(preview), "the privacy card must list it"
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )
    assert report.db.workflows == 1, "purge must erase the workflow it previewed"
    async with db_session_factory() as session:
        left = await workflows_store.count_for_account(session, account_id=account.id)
    assert left == 0, "nothing of the person may survive in workflows"


async def test_preview_and_purge_agree_on_web_people_and_their_sessions(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The web profile, its sign-in rows and admin grant are previewed and erased together."""
    from datetime import UTC, datetime, timedelta

    from daimon.core.stores import web_identities as identities_store
    from daimon.core.stores import web_node_tokens as node_tokens_store
    from daimon.core.stores import web_roles as roles_store
    from daimon.core.stores import web_sessions as sessions_store
    from daimon.testing import make_web_person

    tenant = await make_tenant(db_session, workspace_id="PV_WEB")
    account = await make_account(db_session, tenant=tenant)
    person = await make_web_person(db_session, tenant=tenant, account=account)
    await identities_store.link_identity(
        db_session,
        tenant_id=tenant.id,
        person_id=person.id,
        provider="oidc",
        issuer="https://id.example.com",
        subject="sub-1",
        label="Example",
        groups=(),
    )
    await roles_store.set_workspace_role(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        role="owner",
        granted_by_account_id=None,
    )
    await sessions_store.create_session(
        db_session,
        token_sha256=b"x" * 32,
        provider="oidc",
        issuer="https://id.example.com",
        subject="sub-1",
        people=[person],
        ttl=timedelta(days=1),
        now=datetime.now(tz=UTC),
    )
    await node_tokens_store.upsert_node_token(
        db_session,
        tenant_id=tenant.id,
        person_id=person.id,
        token_key="issuer-1#data",
        access_token_enc=b"a",
        expires_at=datetime.now(tz=UTC),
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.web_people.count == 1, "must count the web profile"
    assert preview.web_admin_grants.count == 1, "must count the admin grant"
    assert "1 web app profile" in summary_line(preview), "the privacy card must list it"
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )
    assert report.db.web_people == 1, "purge must delete the profile it previewed"
    assert report.db.web_admin_grants == 1, "purge must delete the grant it previewed"
    async with db_session_factory() as session:
        live = await sessions_store.get_live_session(
            session, token_sha256=b"x" * 32, now=datetime.now(tz=UTC)
        )
        identities = await identities_store.find_identity(
            session, provider="oidc", issuer="https://id.example.com", subject="sub-1"
        )
        token = await node_tokens_store.get_node_token(
            session, person_id=person.id, token_key="issuer-1#data"
        )
    assert token is None, "the exchanged tokens must go with the person"
    assert live is None, "the browser session must go with the person"
    assert identities == [], "the sign-in identity must go with the person"


async def test_purge_leaves_no_name_or_email_in_the_web_audit_trail(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Audit rows about an erased person or their invite stay, with no name or address."""
    from daimon.core.stores import web_audit as audit_store
    from daimon.core.stores import web_invites as invites_store
    from daimon.testing import make_web_person

    tenant = await make_tenant(db_session, workspace_id="PV_AUDIT")
    account = await make_account(db_session, tenant=tenant)
    person = await make_web_person(
        db_session,
        tenant=tenant,
        account=account,
        display_name="Grace Hopper",
        email="g@example.com",
    )
    now = datetime.now(tz=UTC)
    invite = await invites_store.create_invite(
        db_session,
        tenant_id=tenant.id,
        token_sha256=b"i" * 32,
        kind="invite",
        expires_at=now + timedelta(days=1),
        email="g@example.com",
    )
    await invites_store.set_accepted_by(db_session, invite_id=invite.id, person_id=person.id)
    for action, kwargs in (
        ("Suspended", {"target": "A person", "target_person_id": person.id}),
        ("Created invite", {"target": "An invite", "target_invite_id": invite.id}),
    ):
        await audit_store.record(
            db_session, tenant_id=tenant.id, actor_account_id=None, action=action, at=now, **kwargs
        )
    await db_session.commit()

    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=account.id)

    async with db_session_factory() as session:
        rows = await audit_store.list_recent(session, tenant_id=tenant.id)
    assert {r.action for r in rows} == {"Suspended", "Created invite"}, (
        "the workspace keeps its record of what changed"
    )
    assert {r.target for r in rows} == {"A person", "An invite"}, "targets fall back to a label"
    assert all(r.target_person_id is None and r.target_invite_id is None for r in rows), (
        "the ids of erased people and invites are cleared"
    )
    text = " ".join(f"{r.target} {r.detail}" for r in rows)
    assert "Grace" not in text and "example.com" not in text, "no name or email stays as text"


async def test_collect_purge_preview_credential_requests_matches_purge_account(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Preview counts credential_requests and agrees with purge_account's
    actual deletion count — the right-to-erasure parity contract."""
    tenant = await make_tenant(db_session, workspace_id="pv-cred-req")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="PV_CRED_TARGET",
        tenant=tenant,
        account=account,
    )
    await credential_requests_store.create_credential_request(
        db_session,
        token=mint_request_token(),
        kind="env",
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        account_id=account.id,
        target="OPENAI_API_KEY",
        mcp_server_url=None,
        requester_platform_user_id="PV_CRED_TARGET",
        channel_id="C1",
        expires_at=datetime.now(tz=UTC) + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_test",
        target_name="tester",
        requested_work=None,
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert preview.credential_requests.count == 1, (
        "must count the platform principal's credential-request row"
    )
    assert preview.credential_requests.count == report.db.credential_requests, (
        "preview and purge must agree on credential_requests"
    )


async def test_collect_purge_preview_wizard_sessions_matches_purge_account(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Preview counts wizard_sessions and agrees with purge_account's actual
    deletion count — the right-to-erasure parity contract."""
    tenant = await make_tenant(db_session, workspace_id="pv-wizard")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="PV_WIZARD_TARGET",
        tenant=tenant,
        account=account,
    )
    await make_wizard_session(
        db_session,
        tenant=tenant,
        account=account,
        requester_platform_user_id="PV_WIZARD_TARGET",
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert preview.wizard_sessions.count == 1, (
        "must count the platform principal's wizard_session row"
    )
    assert preview.wizard_sessions.count == report.db.wizard_sessions, (
        "preview and purge must agree on wizard_sessions"
    )


async def test_purge_erases_submitted_and_abandoned_wizard_sessions(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Erasure must not apply a lifecycle filter: open, submitted, and
    abandoned wizard_session rows all carry the user's typed answers and must
    all be gone after purge_account."""
    tenant = await make_tenant(db_session, workspace_id="pv-wizard-lifecycle")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="PV_WIZARD_LIFECYCLE",
        tenant=tenant,
        account=account,
    )
    for status in ("open", "submitted", "abandoned"):
        await make_wizard_session(
            db_session,
            tenant=tenant,
            account=account,
            requester_platform_user_id="PV_WIZARD_LIFECYCLE",
            status=status,
        )
    await db_session.commit()

    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert report.db.wizard_sessions == 3, (
        "purge must delete open, submitted, AND abandoned wizard_session rows"
    )


async def test_collect_purge_preview_message_feedback_matches_purge_account_including_null_account(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Preview counts message_feedback and agrees with purge_account's actual
    deletion count — including the null-account-id vote, the whole point of
    this test."""
    tenant = await make_tenant(db_session, workspace_id="pv-msg-feedback")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="PV_FEEDBACK_TARGET",
        tenant=tenant,
        account=account,
    )
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        message_id="pv-msg-1",
        channel_id="C1",
        platform_user_id="PV_FEEDBACK_TARGET",
        account_id=account.id,
        ma_session_id=None,
        vote="up",
    )
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        message_id="pv-msg-2",
        channel_id="C1",
        platform_user_id="PV_FEEDBACK_TARGET",
        account_id=None,
        ma_session_id=None,
        vote="down",
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert preview.message_feedback.count == 2, (
        "preview must count both the account-keyed vote and the null-account "
        "vote reachable via the platform-user key"
    )
    assert preview.message_feedback.count == report.db.message_feedback, (
        "preview and purge must agree on message_feedback"
    )

    remaining = (
        await db_session.execute(
            select(func.count())
            .select_from(MessageFeedback)
            .where(MessageFeedback.tenant_id == tenant.id)
        )
    ).scalar_one()
    assert remaining == 0, (
        "purge must erase every message_feedback row for this account, including "
        "the one whose account_id was NULL at vote time"
    )


async def test_a_vote_in_a_tenant_without_a_principal_is_erased_by_a_purge_run_there(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Pins the documented remediation for the one erasure residue class.

    A bystander's vote never mints a principal, so a person with an account in
    guild A who reacts in guild B leaves a row attributable only by
    (tenant_B, user) — out of reach of an erasure invoked from guild A. The
    carve-out in `daimon.core.purge`'s docstring says the remedy is to run the
    purge inside guild B, which mints a principal there. This test is what
    keeps that promise honest.
    """
    tenant_a = await make_tenant(db_session, workspace_id="pv-residue-guild-a")
    tenant_b = await make_tenant(db_session, workspace_id="pv-residue-guild-b")
    account = await make_account(db_session, tenant=tenant_a)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="PV_RESIDUE_USER",
        tenant=tenant_a,
        account=account,
    )
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant_b.id,
        platform="discord",
        message_id="pv-residue-1",
        channel_id="C1",
        platform_user_id="PV_RESIDUE_USER",
        account_id=None,
        ma_session_id=None,
        vote="down",
    )
    await db_session.commit()

    from_guild_a = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert from_guild_a.db.message_feedback == 0, (
        "a purge invoked from guild A cannot reach a guild-B vote with no principal there"
    )

    # The documented remediation: taking any action in guild B that mints a
    # principal brings (tenant_B, user) into the key set.
    remediation_account = await make_account(db_session, tenant=tenant_b)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="PV_RESIDUE_USER",
        tenant=tenant_b,
        account=remediation_account,
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=remediation_account.id)
    from_guild_b = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=remediation_account.id
    )

    assert preview.message_feedback.count == 1, (
        "the guild-local preview must show the residual vote the person can now erase"
    )
    assert from_guild_b.db.message_feedback == 1, "the guild-local purge must erase it"
    remaining = (
        await db_session.execute(
            select(func.count())
            .select_from(MessageFeedback)
            .where(MessageFeedback.tenant_id == tenant_b.id)
        )
    ).scalar_one()
    assert remaining == 0, "no residue may survive the documented remediation path"


async def test_github_connect_request_is_previewed_and_purged(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await github_connect_store.record_connect_request(
        db_session,
        tenant_id=tenant.id,
        requester_account_id=account.id,
        agent_id=uuid.uuid4(),
        agent_name="ResearchBot",
    )
    await github_connect_store.create_discord_connect_intent(
        db_session,
        tenant_id=tenant.id,
        requester_account_id=account.id,
        requester_platform_user_id="123",
        agent_id=uuid.uuid4(),
        agent_name="ResearchBot",
        parent_channel_id="456",
        thread_id="789",
        origin_ma_agent_id="agent_1",
        origin_responder_name="ResearchBot",
        requested_work=None,
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.github_connect_requests.count == 1
    assert preview.github_connect_click_intents.count == 1
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )
    assert report.db.github_connect_requests == 1
    assert report.db.github_connect_click_intents == 1


async def test_named_hold_preview_and_purge_follow_each_recipient(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    sender = await make_account(db_session, tenant=tenant)
    first = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    for account, user in ((sender, "9"), (first, "8"), (other, "10")):
        await make_platform_principal(
            db_session, platform="discord", external_id=user, tenant=tenant, account=account
        )
    await make_platform_principal(
        db_session, platform="slack", external_id="8", tenant=tenant, account=first
    )
    digest = uuid.uuid4().hex
    now = datetime.now(UTC)
    db_session.add(
        LeadMailboxMessageRecord(
            tenant_id=tenant.id,
            source_digest=digest,
            mailbox_key="",
            encrypted_message_id=None,
            disposition="expired",
            discovered_at=now,
            expires_at=datetime(1970, 1, 1, tzinfo=UTC),
        )
    )
    db_session.add(
        LeadNamedHold(
            tenant_id=tenant.id,
            source_digest=digest,
            encrypted_link=b"sealed",
            guild_id="1",
            kind="legal",
            recipient_ids=["8", "10"],
            deliveries={},
            created_at=now,
            expires_at=now + timedelta(days=1),
        )
    )
    await db_session.commit()
    assert (
        await collect_purge_preview(sm=db_session_factory, account_id=sender.id)
    ).lead_named_holds.count == 0
    preview = await collect_purge_preview(sm=db_session_factory, account_id=first.id)
    assert preview.lead_named_holds.count == 1
    assert "held mail notice" in summary_line(preview)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=first.id
    )
    assert report.db.lead_named_holds == 1
    assert (
        await collect_purge_preview(sm=db_session_factory, account_id=other.id)
    ).lead_named_holds.count == 1
    async with db_session_factory() as session:
        row = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.tenant_id == tenant.id)
        )
        assert row is not None and row.recipient_ids == ["10"]


async def test_collect_purge_preview_matches_purge_account_coverage_field_for_field() -> None:
    """If `PurgeReport` grows a new int field, `PurgePreview` MUST mirror it.

    The mapping documents the intentional folding of `cli_principals` +
    `platform_principals` into `linked_principals`. Any NEW `PurgeReport` field
    without a corresponding `PurgePreview` row breaks this assertion — which is
    the whole point: undercounting the cascade preview violates the right-to-erasure
    contract the /privacy surface relies on.
    """
    preview_fields = set(PurgePreview.model_fields.keys())
    report_fields = set(PurgeReport.model_fields.keys())

    # Mapping: PurgeReport field name -> PurgePreview field name.
    mapping: dict[str, str] = {
        "cli_principals": "linked_principals",
        "platform_principals": "linked_principals",
        "principal_links": "principal_links",
        "lead_intakes": "lead_intakes",
        "lead_named_holds": "lead_named_holds",
        "routines": "routines",
        "watches": "watches",
        "user_configs": "user_configs",
        "accounts": "account",
        "user_skills": "user_skills",
        "github_connect_requests": "github_connect_requests",
        "github_connect_click_intents": "github_connect_click_intents",
        "github_user_links": "github_user_links",
        "mcp_tokens": "mcp_tokens",
        "tag_opt_outs": "tag_opt_outs",
        "door_offers": "door_offers",
        "company_data_changes": "company_data_changes",
        "file_grants": "file_grants",
        "dm_picks": "dm_picks",
        "dm_rules": "dm_rules",
        "dm_grant_users": "dm_grant_users",
        "connector_tokens": "connector_tokens",
        "gemini_records": "gemini_records",
        "selfhosted_operations": "selfhosted_operations",
        "slack_user_tokens": "slack_user_tokens",
        "slack_turn_contexts": "slack_turn_contexts",
        "direct_message_conversations": "direct_message_conversations",
        "dm_carry_overs": "dm_carry_overs",
        "held_timers": "held_timers",
        "credential_requests": "credential_requests",
        "task_continuations": "task_continuations",
        "turn_outcomes": "turn_outcomes",
        "thread_sessions": "thread_sessions",
        "switch_cards": "switch_cards",
        "long_job_cancel_audit": "long_job_cancel_audit",
        "secret_shares": "secret_shares",
        "wizard_sessions": "wizard_sessions",
        "message_feedback": "message_feedback",
        "support_escalations": "support_escalations",
        "support_requests_anonymized": "support_requests_anonymized",
        "support_person_limits": "support_person_limits",
        "support_settlers_cleared": "support_settlers_cleared",
        "daimon_admins": "daimon_admins",
        "agent_post_requesters": "agent_post_requesters",
        "agent_chat_session_links": "agent_chat_session_links",
        "platform_user_names": "platform_user_names",
        "away_statuses": "away_statuses",
        "teams_messages": "teams_messages",
        "microsoft_user_tokens": "microsoft_user_tokens",
        "artifacts": "artifacts",
        "artifact_mentions": "artifact_mentions",
        "web_people": "web_people",
        "web_admin_grants": "web_admin_grants",
        "monitored_events": "monitored_events",
        "workflows": "workflows",
        "ops_events": "ops_events",
        "selfhosted_memories": "selfhosted_memories",
        "personal_repo_memories": "personal_repo_memories",
        "mux_slots": "mux_slots",
        "mux_binding_generations": "mux_binding_generations",
        "mux_journal_sessions": "mux_journal_sessions",
        "mux_journal_events": "mux_journal_events",
        "mux_leases": "mux_leases",
        "mux_release_requests": "mux_release_requests",
        "mux_operations": "mux_operations",
        "host_call_cards": "host_call_cards",
        "write_proofs": "write_proofs",
        "account_external_ids": "account_external_ids",
        "pending_identity_links": "pending_identity_links",
        "access_policy_notes": "access_policy_notes",
        "github_user_access": "github_user_access",
        "routine_tool_approvals": "routine_tool_approvals",
        "prompt_rewrite_backups": "prompt_rewrite_backups",
        "connection_approvals": "connection_approvals",
        "connection_shares": "connection_shares",
        "connection_consents": "connection_consents",
        "message_choices": "message_choices",
    }

    uncovered = report_fields - set(mapping.keys())
    assert not uncovered, (
        f"PurgeReport has new field(s) {uncovered} not mapped to PurgePreview. "
        f"Update daimon.core.privacy.PurgePreview (and collect_purge_preview) "
        f"to mirror them — preview would otherwise undercount the cascade."
    )

    targets = set(mapping.values())
    missing_targets = targets - preview_fields
    assert not missing_targets, (
        f"PurgePreview is missing target fields {missing_targets} that the mapping "
        f"declares — fix the mapping or add the fields."
    )

    # PurgePreviewRow shape sanity — every preview field must be a PurgePreviewRow.
    for name in preview_fields:
        annotation = PurgePreview.model_fields[name].annotation
        assert annotation is PurgePreviewRow, (
            f"PurgePreview.{name} must be a PurgePreviewRow, got {annotation}"
        )


async def test_purge_covers_every_account_or_principal_scoped_table() -> None:
    """Schema-reflecting drift guard: any table an account purge could reach must
    be deleted by the orchestrator or on the documented carve-out allowlist.

    Replaces a field-parity-only guard that was structurally blind to a table the
    purge never knew about — exactly how mcp_tokens slipped through. The reflected
    schema is the source of truth; PURGED and ALLOWLIST are the human dispositions.
    A table is in scope if it has an FK to accounts.id, a principal_id column, or a
    UUID account id column with no FK at all.
    """
    # Tables the orchestrator deletes, keyed by why they are in scope.
    purged: dict[str, str] = {
        "file_grants": "account_id FK -> accounts.id; file_grants.delete_for_account",
        "tag_opt_outs": "account_id PK/FK -> accounts.id; tag_opt_outs.delete_for_account",
        "dm_agent_picks": "account_id FK -> accounts.id; dm_access.delete_picks_for_account",
        "watches": "owner_account_id FK; explicit erasure also deletes evidence and pending wakes",
        "watch_notice_receipts": "owner_account_id FK cascade; watches.delete_for_account deletes receipts",
        "watch_credentials": "owner_account_id FK cascade; watches.delete_for_account deletes keys",
        "selfhosted_resource_operations": "account UUID stored as account_id text",
        "long_job": "accounts.id FK cascade; cancellation audit cascades from the job",
        "agent_chat_conversation": "accounts.id FK cascade; its charts are swept once no conversation holds them",
        "neutral_agent_revisions": "accounts.delete_account deletes rows (no FK)",
        "neutral_skill_versions": "accounts.delete_account deletes rows (no FK)",
        # Keyed to the asker: a shared thread's framing quoting another participant
        # outlives that person until the 7-day pending carry-over sweep.
        "pending_carry_overs": "accounts.id FK cascade (asker); others' words: 7-day sweep",
        "cli_principals": "account_id FK -> accounts.id",
        "platform_principals": "account_id FK -> accounts.id",
        "user_config": "account_id PK/FK -> accounts.id",
        "user_skills": "principal_id",
        "github_connect_requests": "requester_account_id FK -> accounts.id",
        "github_connect_click_intents": "requester_account_id FK -> accounts.id",
        "mcp_tokens": "account_id FK -> accounts.id",
        "contained_sessions": "account_id FK cascade; kept as long as the account",
        "connector_tokens": "account_id FK -> accounts.id; agent-wide rows (NULL) stay",
        "coding_key_claims": "account_id FK -> accounts.id; counted and deleted with mcp_tokens",
        "wizard_session": "account_id FK -> accounts.id",
        "message_feedback": "account_id FK -> accounts.id",
        "support_escalations": "account_id FK -> accounts.id; limit rows anonymized, not deleted",
        "support_person_limits": "the person's rows deleted by platform user; set_by is SET NULL",
        "direct_message_conversations": "account_id FK -> accounts.id",
        # The web app: a person, with their identities, tokens and browser sessions, and
        # the admin grants of the account.
        "artifacts": "owner_account_id FK cascade; erasure drops page watches",
        "artifact_documents": "updated_by_account_id SET NULL; artifact_pages.erase_account_pages",
        "web_people": "account_id FK -> accounts.id",
        "monitored_events": "account_id FK -> accounts.id; monitoring.delete_for_account",
        # workflows.erase_for_account: private workflows (with runs) deleted, shared ones
        # needs_owner, access and answers deleted, answer text cleared, runs' triggered_by
        # tombstoned. Other person columns are attribution only, ON DELETE SET NULL.
        **dict.fromkeys(
            (
                "workflows",
                "workflow_versions",
                "workflow_access",
                "workflow_grants",
                "workflow_publish_requests",
                "workflow_trigger_secrets",
                "workflow_runs",
                "workflow_waits",
                "workflow_wait_answers",
                "workflow_proposals",
                "workflow_wait_posts",
                "workflow_step_activity",
            ),
            "accounts.id FKs; workflows.erase_for_account",
        ),
        "company_data_calls": "account_id FK -> accounts.id, SET NULL: usage counts keep the row",
        "connection_run_asks": "account_id FK -> accounts.id, SET NULL: a task and a connection id",
        "company_data_changes": "account_id FK -> accounts.id",
        "ops_events": "account_id FK -> accounts.id; ops_events.delete_for_account",
        "gemini_records": "account_id with no FK; gemini.delete_records_for_account",
        "workspace_admins": "account_id FK -> accounts.id",
        # The person's user id leaves every grant; updated_by is SET NULL.
        "daimon_admins": "subject_id and granted_by are erased by platform principal",
        # Text account_id / principal_id with no FK: erased by `stores.mux_erasure`,
        # except operations against a shared slot, which are counted as retained.
        "operation": "text account_id and principal_id (mux erasure)",
        # UUID account ids with no FK, deleted by `stores.account_records`.
        "task_continuations": "requester_account_id (account_records)",
        "turn_outcomes": "account_id (account_records)",
        "thread_sessions": "account_id (account_records)",
        "credential_requests": "account_id; by principal, then account_records",
        "backend_switch_cards": "account_id (account_records)",
        "slack_turn_contexts": "account_id; slack_turn_contexts.delete_turn_contexts_for_account",
        "gemini_runtime_state": "account_id; gemini_runtime_state.delete_records_for_account",
        "security_audit_events": "account_id erased by security_audit.erase_account_for_privacy",
        "agent_personal_memory_store": "account_id; deleted with the person's memory stores",
        "selfhosted_memory_stores": "account_id, no FK; selfhosted_memory.delete_for_account",
        "long_job_cancel_audit": "owner_account_id and requested_by (account_records)",
        "mcp_oauth_flows": "cascades from its credential request",
        # An agent-chat session's record of where it came from: erasure clears its grant,
        # channel and account (`erasure.ERASABLE`, `agent_chat_session_links`).
        "usage_reconcile_progress": "agent_chat_account_id, no FK; cleared with grant and channel",
        # A person's accounts elsewhere and the ties held for their chat user ids
        # (`erasure.ERASABLE`); who made a tie for someone else is ON DELETE SET NULL.
        "account_external_ids": "account_id FK cascade; external_ids.delete_for_account",
        "pending_identity_links": "by chat user id and by value; external_ids.delete_pending_for_*",
    }
    # Intentional exclusions, each justified inline.
    allowlist: frozenset[str] = frozenset(
        {
            # Tenant-scoped (PK tenant_id); the only accounts.id FK is the nullable
            # provenance column agent_name_set_by_account_id with ON DELETE SET NULL,
            # so an account purge auto-severs the link without deleting the
            # tenant-shared config row (deleting it would erase co-tenants' data).
            # Not an erasure gap.
            "channel_config",
            "tenant_config",
            # A page's version history: who published it is SET NULL, the page's own.
            "artifact_versions",
            # Shared setup binding attribution uses SET NULL on creator erasure;
            # deleting the conversation would destroy other participants' work.
            "thread_agent_bindings",
            # delete_account explicitly removes this person's user-scope directives;
            # shared entries belong to the repo and retain content with attribution
            # severed by ON DELETE SET NULL. Never erase other participants' memories.
            "repo_memory",
            # Active-turn authority is ephemeral, carries no conversation content,
            # and is automatically erased by accounts.id ON DELETE CASCADE.
            # The store tests verify this; it needs no separately reported category.
            "turn_origins",
            # Owner records cascade with account erasure, including conversation
            # metadata. Labelled machines then have no registration and are deleted
            # by the scheduler orphan sweep; Daimon calls lose their owner authority.
            "compute_sessions",
            # Background command rows (with their output tail) cascade with the
            # account and with their session; the machine files go with the app.
            "compute_tasks",
            # Who may edit an agent: no content, and ON DELETE CASCADE with
            # accounts.id, after which the agent is admin-only again.
            "agent_owner",
            # Same shape for co-owners: the person's own row is ON DELETE CASCADE with
            # accounts.id, and the admin who added them is ON DELETE SET NULL, so erasing
            # either account never leaves an identifier behind. Covered by
            # test_agent_co_owners.py.
            "agent_co_owners",
            # A person's unsaved web edit of an agent: ON DELETE CASCADE with
            # accounts.id, so erasing the account drops it.
            "agent_drafts",
            # The tenant agent's applied versions; the author is ON DELETE SET NULL.
            "agent_versions",
            # Same shape: a previewed skill add waits at most 15 minutes for its
            # person's reply, holds only a content hash, and cascades with accounts.id.
            "pending_skill_adds",
            # Same shape: a gated call waits at most a day for its requester's press,
            # and its requester_account_id cascades with accounts.id.
            "host_call_cards",
            # A tenant-wide channel budget; the only accounts.id FK is the admin
            # who set it, set_by_account_id with ON DELETE SET NULL.
            "channel_budgets",
            # Same shape: a tenant-wide spend allowance (created_by_account_id) and a
            # ledger entry (actor_account_id), each with ON DELETE SET NULL.
            "spend_allowances",
            "tenant_ledger",
            # A tenant-wide channel skill; the only accounts.id FK is the admin
            # who added it, added_by_account_id with ON DELETE SET NULL.
            "channel_skills",
            # An avatar belongs to the tenant's agent, not the uploader. The
            # nullable uploader reference is severed by ON DELETE SET NULL;
            # tenant deletion cascades to the avatar itself.
            "agent_avatars",
            # Tenant/agent-scoped, no account/principal column — "purge account X"
            # is undefined for them; deferred to a future tenant-purge path.
            "agent_files",
            "agent_google_binding",
            # Billing carve-outs retained for integrity.
            "usage_events",
            "tenant_user_caps",
            # Tenant-scoped billing record; the only accounts.id FK is the nullable
            # redeemed_by_account_id with ON DELETE SET NULL, so erasure severs who
            # redeemed a code while the tenant keeps its credit history.
            "promo_redemptions",
            # Same shape for a channel code's redemptions: the nullable
            # redeemed_by_account_id is ON DELETE SET NULL, and the severed row
            # still counts toward the channel's cap.
            "promo_channel_redemptions",
            # A refused redeem attempt holds no content, lives 15 minutes for the
            # throttle, and its account_id is ON DELETE CASCADE.
            "promo_redeem_failures",
            # Repo authorization and grants belong to the tenant. Their nullable
            # creator references are erased by ON DELETE SET NULL.
            "tenant_github_repos",
            # An invitation is single-use and disappears with its requesting
            # account; its encrypted flow rows cascade from the invitation.
            "github_connect_invitations",
            "agent_github_grants",
            # Drafts belong to the tenant; deleting an account clears the
            # nullable actor reference and leaves the pending repo choice.
            "agent_github_grant_drafts",
            # A request is personal to the asker and cascades with their account.
            "github_access_requests",
            # A recipient's private card row cascades with their account.
            "github_access_request_deliveries",
            # Browser link attempts last ten minutes and cascade with the account.
            "github_personal_link_intents",
            # Connect Microsoft links last ten minutes and cascade with the account.
            "microsoft_sign_ins",
            # The account link is removed by ON DELETE CASCADE. A token's
            # requester reference is erased by SET NULL and its GitHub user ID
            # is explicitly cleared; its recorded link
            # generation then fails the inventory sweeper's link check.
            "account_github_links",
            "github_issued_tokens",
            # The vault belongs to a tenant session. Erasure clears its requester
            # FK; the scheduler then retires the orphaned session and vault
            # instead of renewing its tokens as a headless requester.
            "github_app_session_vaults",
            # A GitHub router session holds a bearer hash and ids, no content.
            # Erasure closes the person's open records, then ON DELETE SET NULL
            # clears account_id; a closed record authenticates nothing.
            "github_router_sessions",
            # The erasure fence's tombstone of a principal: a bare id with no content,
            # kept on purpose so a stale writer naming an erased principal is refused.
            "erased_principal",
            # A pending chat grant lives 15 minutes and both account references
            # are ON DELETE CASCADE, so erasing the account removes it.
            "github_grant_proposals",
            # The web app's admin audit trail: the only accounts.id FK is the actor,
            # actor_account_id with ON DELETE SET NULL, so erasure severs who acted while
            # the workspace keeps its record of what changed. A person or invite it is
            # about is an id that clears when they go; the text names no one.
            "web_audit",
            # An admin's resolve or mute of an issue: the only accounts.id FK is who did
            # it, by_account_id with ON DELETE SET NULL; the state names no one else.
            "ops_issue_states",
            # Channel setting changes: the only accounts.id FK is the actor, ON DELETE
            # SET NULL; the values name agents and amounts, never a person.
            "channel_changes",
            # A workspace's invite links: the only accounts.id FK is the admin who made
            # one, ON DELETE SET NULL. An accepted invite cascades with its person.
            "web_invites",
            # A workspace's server skill mirrors: the only accounts.id FK is who added
            # one, ON DELETE SET NULL; the mirror is the workspace's, not theirs.
            "server_skills",
            # Place settings (a feature's On/Off at a workspace, agent, channel or thread)
            # shared by everyone there; `set_by` is attribution only, severed by
            # ON DELETE SET NULL. Deleting the row would change the place for others.
            "feature_values",
            # Erasure bookkeeping: the work queue of upstream deletes, and the bare
            # tombstone that refuses a stale writer naming an erased account.
            "privacy_session_deletes",
            # Saved provider object ids, kinds and retry counts must outlive account
            # erasure so deletion can finish there; tenant deletion cascades them.
            "gemini_pending_deletes",
            "erased_account",
            # A receiver relationship survives account and tenant deletion. Confirmation
            # removes it. An unconfirmed closure clears account_id and keeps the restricted
            # request ID, receiver, operator and time under security_audit_days.
            "erasure_work",
            # An imported timer's note waits for an operator to confirm it and is emptied
            # when settled; account_id is ON DELETE CASCADE, so erasing the account removes it.
            "held_timers",
            # Support limits, menus and channels are tenant config; `set_by_account_id`
            # is attribution only, severed by ON DELETE SET NULL. A person's own
            # limit rows are deleted by platform user (`support_person_limits`).
            "support_limits",
            "support_menus",
            "support_menu_places",
            "support_channels",
            # Discord's own statement of who is in a server (a member's user id, role ids
            # and time-out) and of a channel's overwrites, some naming a member. The next
            # sync writes them back, and deleting a current member's row could open a room
            # they cannot see. A member row goes when the person leaves the server
            # (`discord_raw_facts.drop_members`) or the install ends; a member overwrite
            # when its channel goes, a whole-set replace no longer lists it, or the
            # install ends.
            "discord_member_facts",
            "discord_overwrite_facts",
            # The numbers of a workspace's access policy writes. Erasure clears the notes
            # (`why`, `approved_by`) the person typed on their own writes
            # (`access_policy_notes`), then who wrote them is ON DELETE SET NULL. A note
            # another admin typed may name the person; it is the workspace's record and
            # stays until the workspace is retired.
            "access_policy_revisions",
            # An operator's decision before switching Spaces on: `decided_by` is a name
            # typed by whoever ran the switch, tied to no account or chat user id
            # (`spaces.record_decision`). It is the workspace's record and goes when the
            # workspace is retired (tenant_id ON DELETE CASCADE).
            "space_switch_decisions",
            # A workspace's connections, with the tools and skills they list and the agents
            # they were given to: the workspace's setup. The only account columns are who
            # added, reviewed or gave one, ON DELETE SET NULL.
            "connections",
            "connection_tools",
        }
    )
    assert allowlist <= set(Base.metadata.tables), "an allowlisted table no longer exists"
    # A module that erases its own rows names its tables on its `ERASABLE` entry.
    purged |= {table: f"erasure entry {e.key}" for e in ERASABLE for table in e.tables}

    in_scope: dict[str, str] = {}
    for name, table in Base.metadata.tables.items():
        reasons: list[str] = []
        if any(fk.target_fullname == "accounts.id" for fk in table.foreign_keys):
            reasons.append("FK->accounts.id")
        if "principal_id" in table.columns:
            reasons.append("principal_id column")
        if any(
            (column.name == "account_id" or column.name.endswith("_account_id"))
            and isinstance(column.type, Uuid)
            and not column.foreign_keys
            for column in table.columns
        ):
            reasons.append("account id column without FK")
        if reasons:
            in_scope[name] = ", ".join(reasons)

    uncovered = {
        name: why for name, why in in_scope.items() if name not in purged and name not in allowlist
    }
    assert not uncovered, (
        f"Account/principal-scoped table(s) {sorted(uncovered)} are neither purged by "
        f"daimon.core.purge nor on the documented carve-out allowlist. Wire a delete "
        f"into purge.py (+ PurgeReport/PurgePreview) or add the table to the allowlist "
        f"in this test with a justification. In-scope because: {uncovered}"
    )


async def test_every_mux_table_and_text_account_column_has_a_disposition() -> None:
    """Each provider-neutral table says what account erasure does with it.

    The account FK / principal_id drift guard above cannot see these tables' ownership:
    their account is plain text with no foreign key. The reflected schema finds every
    table that hangs off a slot, binding or journal head, or carries a text account or
    principal column, and each must have an explicit disposition in `stores.mux_erasure`
    (or be one of the tables another test covers).
    """
    from daimon.core.stores.mux_erasure import JSON_OWNERSHIP_FIELDS, TABLE_DISPOSITIONS
    from sqlalchemy import Text

    parents = {"provider_binding_slot", "provider_binding", "journal_session"}
    hanging_off_a_slot = {
        name
        for name, table in Base.metadata.tables.items()
        if any(fk.column.table.name in parents for fk in table.foreign_keys)
    }
    text_account_columns = {
        name
        for name, table in Base.metadata.tables.items()
        if any(
            column.name in {"account_id", "principal_id", "legacy_account_id"}
            and isinstance(column.type, Text)
            for column in table.columns
        )
    }
    # Text principal columns that also carry an accounts.id FK, or an account-keyed
    # receipt table; each is deleted by the purge and listed in the test above.
    purged_elsewhere = {
        "neutral_agent_revisions",
        "neutral_skill_versions",
        "selfhosted_resource_operations",
    }
    undisposed = (
        (parents | hanging_off_a_slot | text_account_columns)
        - set(TABLE_DISPOSITIONS)
        - purged_elsewhere
    )
    assert not undisposed, f"mux table(s) {sorted(undisposed)} have no erasure disposition"
    assert set(TABLE_DISPOSITIONS) <= set(Base.metadata.tables), "disposition for a removed table"
    assert all(TABLE_DISPOSITIONS.values()), "every disposition must say what happens"
    for path, why in JSON_OWNERSHIP_FIELDS.items():
        table = path.split(".")[0].split(" ")[0]
        assert table in TABLE_DISPOSITIONS and why, f"{path} names a table with no disposition"
    assert {
        "provider_binding_slot",
        "provider_binding",
        "thread_lease",
        "thread_provider_release",
        "operation",
        "journal_session",
        "journal",
        "usage_observation",
        "accounting_outbox",
        "channel_config_revision",
    } <= set(TABLE_DISPOSITIONS), "a mux table lost its disposition"


async def test_account_purge_removes_selfhosted_receipts_and_keeps_shared_resources(
    db_session, db_session_factory
):
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from mux.contracts.ids import ModelRef, PageRequest, Scope
    from mux.contracts.resources import AgentFilter, AgentSpec
    from mux.profiles.selfhosted import LOOP

    tenant = await make_tenant(db_session)
    first = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agents = SelfHostedAgents(db_session_factory)
    for account, name in ((first, "first"), (other, "other")):
        caller = Scope(
            tenant_id=str(tenant.id),
            account_id=str(account.id),
            principal_id=name,
            authorization_id="test",
        )
        await agents.create(
            caller,
            AgentSpec(name=name, model=ModelRef(provider=LOOP.provider, id="gpt-6-luna")),
            key="create",
        )
    preview = await collect_purge_preview(sm=db_session_factory, account_id=first.id)
    assert preview.selfhosted_operations.count == 1
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=first.id
    )
    assert report.db.selfhosted_operations == 1
    remaining = await collect_purge_preview(sm=db_session_factory, account_id=other.id)
    assert remaining.selfhosted_operations.count == 1
    caller = Scope(
        tenant_id=str(tenant.id),
        account_id=str(other.id),
        principal_id="other",
        authorization_id="test",
    )
    assert len((await agents.list(caller, filters=AgentFilter(), page=PageRequest())).data) == 2
    assert (
        await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=first.id)
    ).db.selfhosted_operations == 0


async def test_erasure_previews_and_deletes_self_hosted_personal_memory_even_archived(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A person's self-hosted personal memory is shown before erasure and erased, archived
    stores included; another person's stays."""
    from daimon.core.memory_store import selfhosted_store
    from daimon.core.stores import selfhosted_memory
    from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, personal_scope

    tenant = await make_tenant(db_session)
    first = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent_id = uuid.uuid4()
    for scope, owner in (
        (personal_scope(first.id), first.id),
        (personal_scope(other.id), other.id),
        (SHARED_SCOPE, None),
    ):
        store = await selfhosted_store(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent_id,
            scope=scope,
            create=True,
            account_id=owner,
        )
        assert store is not None and await store.create("/a.md", "x"), f"seeded {scope}"
    async with db_session_factory() as session, session.begin():
        await selfhosted_memory.archive_stores_for_agent(
            session, tenant_id=tenant.id, agent_id=agent_id
        )

    preview = await collect_purge_preview(sm=db_session_factory, account_id=first.id)
    assert preview.selfhosted_memories.count == 1, "the archived personal memory is counted"
    assert "1 personal memory file" in held_lines(preview), "and named to the person"
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=first.id
    )
    assert report.db.selfhosted_memories == 1, "erased"
    async with db_session_factory() as session:
        assert await selfhosted_memory.count_for_account(session, account_id=other.id) == 1, (
            "another person's memory stays"
        )


async def test_erasure_names_and_deletes_personal_repository_memory_only(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core._models import RepoMemory

    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    for scope in ("user", "repo"):
        db_session.add(
            RepoMemory(
                tenant_id=tenant.id,
                repo_id=17,
                name=scope,
                title="Style",
                body="Use tabs.",
                kind="directive",
                scope=scope,
                created_by_account_id=person.id,
            )
        )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=person.id)
    assert "1 personal repository memory" in held_lines(preview), "named, the shared one is not"
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=person.id
    )
    assert report.db.personal_repo_memories == 1, "erased as previewed"
    async with db_session_factory() as session:
        left = (await session.scalars(select(RepoMemory.name))).all()
    assert left == ["repo"], "the shared memory stays"


async def test_collect_purge_preview_linked_principals_example_omits_platform_names(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="42",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)

    assert preview.linked_principals.example is not None
    assert preview.linked_principals.example == "42", (
        "linked account examples must not name another chat platform"
    )


def test_legal_links_hide_terms_until_the_operator_sets_one() -> None:
    """Privacy is always linked; terms only once `DAIMON_TERMS_URL` is set."""
    from daimon.core.config import Settings
    from daimon.core.privacy import legal_links

    base: dict[str, object] = {"database": {"url": "postgresql+asyncpg://u:p@h/db"}}
    bare = legal_links(Settings(_env_file=None, **base))  # pyright: ignore[reportCallIssue, reportArgumentType]
    full = legal_links(
        Settings(  # pyright: ignore[reportCallIssue]
            _env_file=None,  # pyright: ignore[reportCallIssue]
            privacy_policy_url="https://example.com/privacy",  # pyright: ignore[reportArgumentType]
            terms_url="https://example.com/terms",  # pyright: ignore[reportArgumentType]
            **base,  # pyright: ignore[reportArgumentType]
        )
    )
    assert bare.privacy.endswith("PRIVACY.md"), "the default policy link is the in-repo page"
    assert bare.terms is None, "no terms link by default"
    assert (full.privacy, full.terms) == (
        "https://example.com/privacy",
        "https://example.com/terms",
    ), "both links come from the operator's settings"


async def test_account_erasure_counts_and_removes_live_revoked_and_expired_personal_keys(
    db_session,
    db_session_factory,
):
    from datetime import UTC, datetime, timedelta

    from daimon.core.stores import mcp_tokens, security_audit, web_audit

    tenant = await make_tenant(db_session, workspace_id="123")
    account = await make_account(db_session, tenant=tenant)
    other_tenant = await make_tenant(db_session, workspace_id="456")
    other = await make_account(db_session, tenant=other_tenant)
    await db_session.commit()
    baseline = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    now = datetime.now(UTC).replace(microsecond=0)
    ids = [uuid.uuid4() for _ in range(4)]
    for jti, actor, home, issued in (
        (ids[0], account, tenant, now),
        (ids[1], account, tenant, now),
        (ids[2], account, tenant, now - timedelta(days=31)),
        (ids[3], other, other_tenant, now),
    ):
        await mcp_tokens.create_mcp_token_row(
            db_session,
            jti=jti,
            account_id=actor.id,
            tenant_id=home.id,
            agent_id=None,
            kind="cli",
            purpose="internal",
            label="company-data-read",
            created_at=issued,
            expires_at=issued + timedelta(days=30),
        )
    await mcp_tokens.revoke_mcp_token(db_session, jti=ids[1], now=now)
    await security_audit.append_event(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=None,
        platform="discord",
        platform_user_id="1001",
        tool_name="auth/verify",
        operation=None,
        outcome="denied",
        reason="personal_read_credential",
        token_jti=ids[0],
        token_kind="cli",
        content_hmac="content-digest",
    )
    await web_audit.record(
        db_session,
        tenant_id=tenant.id,
        actor_account_id=account.id,
        at=now,
        action="Created a company-data key",
        target="Profile",
    )
    await db_session.commit()
    inventory = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert inventory.mcp_tokens.count == baseline.mcp_tokens.count + 3
    deleted = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )
    assert deleted.db.mcp_tokens == baseline.mcp_tokens.count + 3
    async with db_session_factory() as db:
        assert all([await mcp_tokens.get_mcp_token(db, jti=jti) is None for jti in ids[:3]])
        assert await mcp_tokens.get_mcp_token(db, jti=ids[3]) is not None
        [security] = [
            row
            for row in await security_audit.list_events(db, tenant_id=tenant.id)
            if row.token_jti == ids[0]
        ]
        assert (
            security.account_id,
            security.platform_user_id,
            security.content_hmac,
            security.token_kind,
            security.token_jti,
        ) == (None, None, None, "cli", ids[0])
        [entry] = await web_audit.list_recent(db, tenant_id=tenant.id)
        assert (entry.actor_account_id, entry.action, entry.target, entry.detail) == (
            None,
            "Created a company-data key",
            "Profile",
            None,
        )


@pytest.mark.parametrize(
    "case",
    [
        "home",
        "cli",
        "platform",
        "preserved",
        "opted-out",
        "unrelated",
        "non-chat",
        "unreadable",
        "disappeared",
    ],
)
async def test_deletion_scope_uses_home_linked_and_preserved_receivers(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        home = await make_tenant(
            session, platform="web" if case == "non-chat" else "discord", workspace_id="home"
        )
        account = await make_account(session, tenant=home)
        foreign = await make_tenant(session, workspace_id="foreign")
        if case == "cli":
            await make_cli_principal(session, tenant=foreign, account=account)
        elif case == "platform":
            await make_platform_principal(
                session, tenant=foreign, account=account, platform="discord", external_id="user-1"
            )
        elif case == "unreadable":
            await session.execute(
                update(Tenant).where(Tenant.id == home.id).values(external_id=" bad")
            )
        before = (
            (
                await erasure_work.ensure_work(
                    session,
                    account_id=account.id,
                    workspace="discord:foreign",
                    server="records",
                    issuer="example",
                    origin="https://records.example:443",
                ),
            )
            if case == "preserved"
            else ()
        )

    workspace = {"cli": "foreign", "platform": "foreign", "unrelated": "unrelated"}.get(
        case, "home"
    )
    door = DoorServer.model_validate(
        {
            "name": "records",
            "url": "https://records.example/mcp",
            "issuer": "example",
            "audience": "records",
            "workspaces": [f"discord:{workspace}"],
            "door": {"tools": [], "erasure": case != "opted-out"},
        }
    )
    if case == "disappeared":
        read = privacy_module.read_only_snapshot

        @asynccontextmanager
        async def disappeared(sessions):
            async with sessions.begin() as session:
                assert await accounts.get_account(session, account.id) is not None
                await accounts.delete_account(session, account_id=account.id)
            async with read(sessions) as session:
                yield session

        async def should_not_read(*_args, **_kwargs):
            pytest.fail("the missing account has no receiver relationships to read")

        monkeypatch.setattr(privacy_module, "read_only_snapshot", disappeared)
        monkeypatch.setattr(privacy_module, "subject_of", should_not_read)
        monkeypatch.setattr(erasure_capture, "routes_for_tenants", should_not_read)
        with monkeypatch.context() as reads:
            reads.setattr(erasure_work, "for_account", should_not_read)
            got = await deletion_scope(
                sm, account_id=account.id, doors=(door,), display_name="Example"
            )
    elif case == "unreadable":
        with pytest.raises(StoreError) as error:
            await deletion_scope(sm, account_id=account.id, doors=(), display_name="Example")
        assert str(error.value) == (
            "I couldn't check which connected servers would receive deletion requests. "
            "Please try again."
        )
        return
    else:
        got = await deletion_scope(
            sm,
            account_id=account.id,
            doors=() if case == "preserved" else (door,),
            display_name="Example",
        )

    expected = (
        "This deletes Example's records about you and tries to delete your conversations stored at Anthropic.",
        "Shared agents and their memory stay, and other people may keep using them.",
    )
    if case in ("home", "cli", "platform", "preserved"):
        expected = (
            *expected,
            (
                "Connected servers may also have records about your account, such as sign-ins, links "
                "and search receipts. Deletion requests to those servers may finish later. "
                "Copied messages and files follow their original sources."
            ),
        )
    assert got == expected
    async with sm() as session:
        assert await erasure_work.for_account(session, account_id=account.id) == before
