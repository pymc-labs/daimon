"""A person's accounts elsewhere: one tie per kind on an account, ties held for a chat user
with no account yet, their erasure, and the carry-over of the GitHub links."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import Account, AccountExternalId, AccountGitHubLink, GitHubUserLink
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import external_ids as store
from daimon.core.stores import github_links
from daimon.core.stores.external_ids import EMAIL, GITHUB, ExternalId
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import event, select
from sqlalchemy.engine import Connection
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


async def test_an_account_holds_one_tie_per_kind_found_by_value_in_any_case(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    email = ExternalId(EMAIL, "Ana@Example.com", "admin")
    await store.link(db_session, tenant_id=tenant.id, account_id=ana.id, tie=email)
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=ana.id,
        tie=ExternalId(EMAIL, "ana@example.com", "google_sign_in"),
        made_by=ben.id,
    )
    found = await store.get(db_session, account_id=ana.id, kind=EMAIL)
    assert found is not None and (found.value, found.how) == ("ana@example.com", "google_sign_in")
    assert await store.accounts_with(
        db_session, tenant_id=tenant.id, kind=EMAIL, value="ANA@example.COM"
    ) == [ana.id]
    other = await make_tenant(db_session)
    assert (
        await store.accounts_with(
            db_session, tenant_id=other.id, kind=EMAIL, value="ana@example.com"
        )
        == []
    ), "per tenant"
    assert await store.unlink(db_session, account_id=ana.id, kind=EMAIL) == "ana@example.com"
    assert await store.get(db_session, account_id=ana.id, kind=EMAIL) is None


async def test_a_held_tie_moves_to_the_account_once_it_exists_unless_it_has_its_own(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    for kind, value in ((EMAIL, "held@example.com"), (GITHUB, "42")):
        await store.hold(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="730000000000000001",
            tie=ExternalId(kind, value, "imported"),
        )
    held = await store.held(
        db_session, tenant_id=tenant.id, platform="discord", platform_user_id="730000000000000001"
    )
    assert [(t.kind, t.value) for t in held] == [(EMAIL, "held@example.com"), (GITHUB, "42")]
    account = await make_account(db_session, tenant=tenant)
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        tie=ExternalId(GITHUB, "7", "discord_oauth"),
    )
    moved = await store.apply_pending(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="730000000000000001",
        account_id=account.id,
    )
    assert moved == 1, "the email moves; the account's own GitHub tie stays"
    email = await store.get(db_session, account_id=account.id, kind=EMAIL)
    assert email is not None and (email.value, email.platform_user_id) == (
        "held@example.com",
        "730000000000000001",
    )
    github = await store.get(db_session, account_id=account.id, kind=GITHUB)
    assert github is not None and github.value == "7"
    assert not await store.held(
        db_session, tenant_id=tenant.id, platform="discord", platform_user_id="730000000000000001"
    ), "nothing stays held"


async def test_add_if_free_never_replaces_a_tie_or_a_held_tie(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    own = ExternalId(EMAIL, "own@example.com", "google_sign_in")
    await store.link(db_session, tenant_id=tenant.id, account_id=account.id, tie=own)
    imported = ExternalId(EMAIL, "old@example.com", "imported", None, "discord", "1")
    there = await store.add_if_free(
        db_session, tenant_id=tenant.id, account_id=account.id, tie=imported
    )
    assert there is not None and there.value == "own@example.com", "the person's own stays"
    gh = ExternalId(GITHUB, "42", "imported", None, "discord", "1")
    assert (
        await store.add_if_free(db_session, tenant_id=tenant.id, account_id=account.id, tie=gh)
        is None
    )
    again = await store.add_if_free(db_session, tenant_id=tenant.id, account_id=account.id, tie=gh)
    assert again is not None and again.value == "42"

    first = ExternalId(EMAIL, "a@example.com", "imported", None, "discord", "2")
    assert (
        await store.add_if_free(db_session, tenant_id=tenant.id, account_id=None, tie=first) is None
    )
    other = ExternalId(EMAIL, "b@example.com", "imported", None, "discord", "2")
    held = await store.add_if_free(db_session, tenant_id=tenant.id, account_id=None, tie=other)
    assert held is not None and held.value == "a@example.com", "a held tie stays"


async def test_erasure_counts_and_removes_a_persons_ties_and_held_ties(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        tie=ExternalId(EMAIL, "a@x", "admin"),
    )
    who = {"tenant_id": tenant.id, "platform": "discord", "platform_user_id": "730000000000000002"}
    await store.hold(db_session, **who, tie=ExternalId(EMAIL, "b@x", "imported"))
    assert await store.count_for_account(db_session, account_id=account.id) == 1
    assert await store.count_pending_for_platform_user(db_session, **who) == 1
    assert await store.delete_for_account(db_session, account_id=account.id) == 1
    assert await store.delete_pending_for_platform_user(db_session, **who) == 1
    assert await store.count_for_account(db_session, account_id=account.id) == 0
    assert await store.count_pending_for_platform_user(db_session, **who) == 0


async def _github_link(
    session: AsyncSession, account_id: uuid.UUID, github_user_id: int, *, status: str = "active"
) -> None:
    session.add(
        GitHubUserLink(
            github_user_id=github_user_id,
            login=f"user{github_user_id}",
            encrypted_access_token=b"sealed-access",
            encrypted_refresh_token=b"sealed-refresh",
            access_expires_at=NOW + timedelta(hours=8),
            refresh_expires_at=NOW + timedelta(days=180),
            token_generation=3,
            link_generation=2,
            status=status,
        )
    )
    await session.flush()
    session.add(
        AccountGitHubLink(
            account_id=account_id,
            github_user_id=github_user_id,
            platform="discord",
            platform_user_id="730000000000000003",
            verified_via="discord_oauth",
        )
    )
    await session.flush()


async def _github_ties(session: AsyncSession) -> dict[uuid.UUID, tuple[object, ...]]:
    rows = await session.execute(
        select(AccountExternalId)
        .where(AccountExternalId.kind == GITHUB)
        .execution_options(populate_existing=True)
    )
    return {
        r.account_id: (
            r.value,
            r.label,
            r.how,
            r.status,
            r.token_generation,
            r.link_generation,
            r.encrypted_access_token,
            r.platform_user_id,
        )
        for r in rows.scalars()
    }


async def test_the_github_links_carry_over_and_a_second_copy_follows_their_changes(
    db_session: AsyncSession,
) -> None:
    first, second = await make_tenant(db_session), await make_tenant(db_session)
    ana = await make_account(db_session, tenant=first)
    ben = await make_account(db_session, tenant=second)
    await _github_link(db_session, ana.id, 9001)
    await _github_link(db_session, ben.id, 9002, status="broken")
    before = {k: v for k, v in (await _github_ties(db_session)).items() if k in (ana.id, ben.id)}
    assert before == {}
    assert await store.copy_github_links(db_session) >= 2
    ties = await _github_ties(db_session)
    assert ties[ana.id] == (
        "9001", "user9001", "discord_oauth", "active", 3, 2, b"sealed-access", "730000000000000003"
    )  # fmt: skip
    assert ties[ben.id][3] == "broken", "a broken link carries over broken, in every tenant"
    assert await store.copy_github_links(db_session) == 0, "a second run changes nothing"

    rotated = await github_links.rotate_user_tokens(
        db_session,
        github_user_id=9001,
        expected_generation=3,
        encrypted_access_token=b"sealed-access-2",
        encrypted_refresh_token=b"sealed-refresh-2",
        access_expires_at=NOW + timedelta(hours=16),
        refresh_expires_at=NOW + timedelta(days=181),
    )
    assert rotated
    await github_links.unlink_account(db_session, account_id=ben.id)
    assert ben.id not in await _github_ties(db_session), "a disconnect removes the copy at once"
    assert await store.copy_github_links(db_session) == 1, "the rotated tokens follow"
    assert (await _github_ties(db_session))[ana.id][4:7] == (4, 2, b"sealed-access-2")
    tenant_accounts = select(Account.id).where(Account.tenant_id == first.id)
    assert await store.remove_github_ties(db_session, account_ids=tenant_accounts) == 1
    assert ana.id not in await _github_ties(db_session), "as a retiring workspace removes them"


async def test_the_carry_over_keeps_an_imported_github_tie_until_the_person_signs_in(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    carl = await make_account(db_session, tenant=tenant)
    dana = await make_account(db_session, tenant=tenant)
    for account, number in ((carl, "77"), (dana, "88")):
        tie = ExternalId(GITHUB, number, store.IMPORTED, None, "discord", "730000000000000007")
        assert await store.add_if_free(
            db_session, tenant_id=tenant.id, account_id=account.id, tie=tie
        ) is None  # fmt: skip
    await _github_link(db_session, dana.id, 8801)
    await store.copy_github_links(db_session)
    ties = await _github_ties(db_session)
    assert ties[carl.id][:3] == ("77", None, store.IMPORTED), "no old link, and it stays"
    assert ties[dana.id][:3] == ("8801", "user8801", "discord_oauth"), "the sign-in wins"
    assert await store.copy_github_links(db_session) == 0, "a second run changes nothing"
    assert (await _github_ties(db_session))[carl.id][:3] == ("77", None, store.IMPORTED)

    # The person unlinks with only the imported link: it goes, and the copy keeps it gone.
    assert await github_links.unlink_account(db_session, account_id=carl.id) == 77
    assert carl.id not in await _github_ties(db_session)
    await store.copy_github_links(db_session)
    assert carl.id not in await _github_ties(db_session), "the copy does not bring it back"
    assert await github_links.unlink_account(db_session, account_id=carl.id) is None


def test_a_value_has_one_spelling_per_kind() -> None:
    assert store.normal_value(EMAIL, " Ana@Example.COM ") == "ana@example.com"
    assert store.normal_value(GITHUB, "0505") == store.normal_value(GITHUB, "+505") == "505"
    for bad in ("", "-5", "0", "5 5", "1e3", str(store.GITHUB_MAX + 1)):
        with pytest.raises(ValueError):
            store.normal_value(GITHUB, bad)
    with pytest.raises(ValueError):
        store.normal_value(EMAIL, "not an email")


async def test_add_if_free_takes_a_value_in_its_one_spelling_only(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    tie = ExternalId(GITHUB, "0505", store.IMPORTED, None, "discord", "1")
    with pytest.raises(ValueError):
        await store.add_if_free(db_session, tenant_id=tenant.id, account_id=account.id, tie=tie)


async def test_erasing_an_account_removes_its_ties_and_those_held_for_its_chat_ids(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="900")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="730000000000000005",
        tenant=tenant,
        account=account,
    )
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        tie=ExternalId(EMAIL, "e@x", "admin"),
    )
    held = {"tenant_id": tenant.id, "platform": "discord"}
    await store.hold(
        db_session, **held, platform_user_id="730000000000000005", tie=ExternalId(GITHUB, "1", "x")
    )
    await store.hold(
        db_session, **held, platform_user_id="730000000000000006", tie=ExternalId(GITHUB, "2", "x")
    )
    await db_session.flush()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    report = (
        await purge_account(
            doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
        )
    ).db
    assert (preview.account_external_ids.count, preview.pending_identity_links.count) == (1, 1)
    assert (report.account_external_ids, report.pending_identity_links) == (1, 1)
    assert (
        await store.count_pending_for_platform_user(
            db_session, **held, platform_user_id="730000000000000006"
        )
        == 1
    ), "another person's held tie stays"


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("absent", None),
        ("other_method", None),
        ("broken", None),
        ("imported", "member@example.com"),
        ("other_user", "contradiction"),
        ("other_tenant", "contradiction"),
        ("other_platform", "contradiction"),
        ("malformed", "contradiction"),
        ("not_canonical", "contradiction"),
        ("competing_import", "contradiction"),
        ("competing_broken", "contradiction"),
        ("competing_other_method", "contradiction"),
        ("competing_other_workspace", "member@example.com"),
        ("competing_removed_during_lookup", "contradiction"),
    ],
)
async def test_personal_email_requires_one_matching_import(
    db_clean: None, db_committing_engine: AsyncEngine, case: str, expected: str | None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as writer:
        tenant = await make_tenant(writer)
        account = await make_account(writer, tenant=tenant)
        tie_tenant = await make_tenant(writer) if case == "other_tenant" else tenant
        if case != "absent":
            value = {
                "malformed": "invalid",
                "not_canonical": "Member@example.com",
            }.get(case, "member@example.com")
            writer.add(
                AccountExternalId(
                    tenant_id=tie_tenant.id,
                    account_id=account.id,
                    kind=EMAIL,
                    value=value,
                    how="admin" if case == "other_method" else store.IMPORTED,
                    platform="cli" if case == "other_platform" else "discord",
                    platform_user_id="28" if case == "other_user" else "27",
                    status="broken" if case == "broken" else "active",
                )
            )
        if case.startswith("competing_"):
            holder_tenant = (
                await make_tenant(writer) if case == "competing_other_workspace" else tenant
            )
            holder = await make_account(writer, tenant=holder_tenant)
            writer.add(
                AccountExternalId(
                    tenant_id=holder_tenant.id,
                    account_id=holder.id,
                    kind=EMAIL,
                    value="MEMBER@example.com",
                    how="admin" if case == "competing_other_method" else store.IMPORTED,
                    status="broken" if case == "competing_broken" else "active",
                )
            )

    removed: list[str | None] = []

    async def remove_both_links(_driver_connection: object) -> None:
        async with sessions.begin() as other:
            for linked in (account.id, holder.id):
                removed.append(await store.unlink(other, account_id=linked, kind=EMAIL))

    def after_first_statement(connection: Connection, *_args: object) -> None:
        # The documented way to await from a synchronous event under an async driver.
        connection.connection.dbapi_connection.run_async(remove_both_links)

    async with sessions() as reader:
        evidence = {"tenant_id": tenant.id, "account_id": account.id, "platform_user_id": "27"}
        connection = await reader.connection(
            execution_options={"isolation_level": "READ COMMITTED"}
        )
        during_lookup = case == "competing_removed_during_lookup"
        if during_lookup:
            event.listen(
                connection.sync_connection,
                "after_cursor_execute",
                after_first_statement,
                once=True,
            )
        try:
            if expected == "contradiction":
                with pytest.raises(store.PersonalEmailUnreadable):
                    email = await store.personal_email(reader, **evidence)
                    pytest.fail(f"the reader returned {email!r} instead of refusing")
            else:
                assert await store.personal_email(reader, **evidence) == expected, (
                    "the email must be a matching active import or absent"
                )
        finally:
            if during_lookup:
                event.remove(
                    connection.sync_connection, "after_cursor_execute", after_first_statement
                )
    if during_lookup:
        assert removed == ["member@example.com", "MEMBER@example.com"], (
            "both conflicting links were removed and committed during the lookup"
        )


async def test_personal_email_lookup_failure_is_not_missing_evidence(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as writer:
        tenant = await make_tenant(writer)
        account = await make_account(writer, tenant=tenant)

    failure = OperationalError(None, None, OSError("injected driver failure"))

    def fail_lookup(*_args: object) -> None:
        raise failure

    evidence = {"tenant_id": tenant.id, "account_id": account.id, "platform_user_id": "27"}
    engine = db_committing_engine.sync_engine
    event.listen(engine, "do_execute", fail_lookup)
    try:
        async with sessions() as reader:
            with pytest.raises(OperationalError) as error:
                await store.personal_email(reader, **evidence)
            assert error.value is failure, "the failed lookup must propagate the database exception"
    finally:
        event.remove(engine, "do_execute", fail_lookup)

    async with sessions() as reader:
        assert await store.personal_email(reader, **evidence) is None, (
            "a successful lookup may establish that the tie is absent"
        )
