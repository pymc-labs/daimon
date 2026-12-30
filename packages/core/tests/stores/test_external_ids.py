"""A person's accounts elsewhere: one tie per kind on an account, ties held for a chat user
with no account yet, their erasure, and the carry-over of the GitHub links."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Literal

import httpx
import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.core._models import (
    Account,
    AccountExternalId,
    AccountGitHubLink,
    GitHubAccessQueue,
    GitHubUserLink,
    Tenant,
)
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import external_ids as store
from daimon.core.stores import (
    github_links,
    github_person_identity,
    workspace_members,
)
from daimon.core.stores.external_ids import EMAIL, GITHUB, ExternalId
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    mark_principal_foreign,
)
from daimon.testing.github_api import GitHubUsers
from sqlalchemy import delete, event, select, text, update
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


async def _hold(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    user: str,
    *ties: tuple[str, str],
    platform: str = "discord",
) -> None:
    """Hold imported ties for a chat user with no account, as the import writes them."""
    for kind, value in ties:
        tie = ExternalId(kind, value, store.IMPORTED, None, platform, user)
        assert (
            await store.add_if_free(session, tenant_id=tenant_id, account_id=None, tie=tie) is None
        )


async def _first_message(
    session: AsyncSession, tenant_id: uuid.UUID, user: str, *, platform: str = "discord"
) -> uuid.UUID:
    return (
        await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=user
        )
    ).account_id


async def _links(session: AsyncSession, account_id: uuid.UUID) -> dict[str, str]:
    found = {k: await store.get(session, account_id=account_id, kind=k) for k in (EMAIL, GITHUB)}
    return {k: tie.value for k, tie in found.items() if tie is not None}


async def _held(
    session: AsyncSession, tenant_id: uuid.UUID, user: str, *, platform: str = "discord"
) -> dict[str, str]:
    ties = await store.held(session, tenant_id=tenant_id, platform=platform, platform_user_id=user)
    return {tie.kind: tie.value for tie in ties}


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_a_new_account_takes_the_links_held_for_its_chat_id_and_no_others(
    db_session: AsyncSession, platform: Literal["discord", "slack", "teams"]
) -> None:
    tenant = await make_tenant(db_session, platform=platform)
    other = await make_tenant(db_session, platform=platform)
    await _hold(
        db_session, tenant.id, "1", (EMAIL, "a@example.com"), (GITHUB, "42"), platform=platform
    )
    await _hold(db_session, tenant.id, "2", (EMAIL, "b@example.com"), platform=platform)
    await _hold(db_session, other.id, "1", (EMAIL, "c@example.com"), platform=platform)

    account = await _first_message(db_session, tenant.id, "1", platform=platform)

    assert await _links(db_session, account) == {EMAIL: "a@example.com", GITHUB: "42"}
    email = await store.get(db_session, account_id=account, kind=EMAIL)
    assert email is not None and (email.how, email.platform, email.platform_user_id) == (
        store.IMPORTED,
        platform,
        "1",
    )
    assert await _held(db_session, tenant.id, "1", platform=platform) == {}
    assert await _held(db_session, tenant.id, "2", platform=platform) == {EMAIL: "b@example.com"}
    assert await _held(db_session, other.id, "1", platform=platform) == {EMAIL: "c@example.com"}


async def test_the_links_move_in_the_accounts_own_transaction(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as writer:
        tenant = await make_tenant(writer)
        await _hold(writer, tenant.id, "1", (EMAIL, "a@example.com"))
    async with sessions() as undone:
        account = await _first_message(undone, tenant.id, "1")
        assert await _links(undone, account) == {EMAIL: "a@example.com"}
        await undone.rollback()
    async with sessions() as reader:
        assert await _held(reader, tenant.id, "1") == {EMAIL: "a@example.com"}
        assert await _links(reader, account) == {}


async def test_two_first_messages_at_once_make_one_account_with_its_links(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as writer:
        tenant = await make_tenant(writer)
        await _hold(writer, tenant.id, "1", (EMAIL, "a@example.com"), (GITHUB, "42"))

    async def second() -> uuid.UUID:
        async with sessions.begin() as session:
            return await _first_message(session, tenant.id, "1")

    async with sessions() as first:
        account = await _first_message(first, tenant.id, "1")
        waiting = asyncio.create_task(second())
        async with sessions() as watcher:
            # The second message waits on the first one's uncommitted chat id.
            while not await watcher.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    "AND wait_event_type = 'Lock' AND query LIKE 'INSERT INTO platform_principals%'"
                )
            ):
                assert not waiting.done(), "the second message must wait for the first"
                await watcher.rollback()
                await asyncio.sleep(0.01)
        await first.commit()
    assert await waiting == account
    async with sessions() as reader:
        assert await _links(reader, account) == {EMAIL: "a@example.com", GITHUB: "42"}
        assert await _held(reader, tenant.id, "1") == {}


async def test_an_email_held_for_two_chat_ids_goes_to_neither(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    await _hold(db_session, tenant.id, "1", (EMAIL, "same@example.com"), (GITHUB, "42"))
    await _hold(db_session, tenant.id, "2", (EMAIL, "same@example.com"))
    for user, own in (("1", {GITHUB: "42"}), ("2", {})):
        account = await _first_message(db_session, tenant.id, user)
        assert await _links(db_session, account) == own
        assert await _held(db_session, tenant.id, user) == {EMAIL: "same@example.com"}


async def test_an_email_another_account_has_stays_with_it(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    own = ExternalId(EMAIL, "Taken@Example.com", "admin", status="broken")
    await store.link(db_session, tenant_id=tenant.id, account_id=ana.id, tie=own)
    await _hold(db_session, tenant.id, "1", (EMAIL, "taken@example.com"), (GITHUB, "42"))

    account = await _first_message(db_session, tenant.id, "1")

    assert await _links(db_session, account) == {GITHUB: "42"}
    assert await _held(db_session, tenant.id, "1") == {EMAIL: "taken@example.com"}
    assert await _links(db_session, ana.id) == {EMAIL: "Taken@Example.com"}


async def test_a_removed_link_stays_removed_when_the_person_leaves_and_comes_back(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    who = {"tenant_id": tenant.id, "platform_user_id": "1", "now": NOW}
    await _hold(db_session, tenant.id, "1", (EMAIL, "a@example.com"), (GITHUB, "42"))
    account = await _first_message(db_session, tenant.id, "1")
    assert await store.unlink(db_session, account_id=account, kind=EMAIL) == "a@example.com"

    await workspace_members.delete_member(db_session, **who)
    await workspace_members.upsert_member(db_session, **who, is_admin=False)

    assert await _first_message(db_session, tenant.id, "1") == account
    assert await _links(db_session, account) == {GITHUB: "42"}


@pytest.mark.parametrize("moved", [True, False])
async def test_a_link_does_not_come_back_after_the_account_is_deleted(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], moved: bool
) -> None:
    """`moved=False`: the links were held when the person already had their account."""
    tenant = await make_tenant(db_session)
    if moved:
        await _hold(db_session, tenant.id, "1", (EMAIL, "a@example.com"))
    account = await _first_message(db_session, tenant.id, "1")
    if not moved:
        await _hold(db_session, tenant.id, "1", (EMAIL, "a@example.com"))
    assert await _links(db_session, account) == ({EMAIL: "a@example.com"} if moved else {})
    await db_session.commit()

    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=account)

    again = await _first_message(db_session, tenant.id, "1")
    assert again != account
    assert await _links(db_session, again) == {}
    assert await _held(db_session, tenant.id, "1") == {}


@pytest.mark.parametrize("on_account", [True, False])
async def test_an_erased_link_does_not_come_back_through_a_second_chat_id(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], on_account: bool
) -> None:
    """The erased person had the email on their account, or held for their own chat ids."""
    tenant, other = await make_tenant(db_session), await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    for user in ("1", "2"):
        await make_platform_principal(
            db_session, platform="discord", external_id=user, tenant=tenant, account=account
        )
    if on_account:
        tie = ExternalId(EMAIL, "Same@example.com", store.IMPORTED, None, "discord", "1")
        await store.link(db_session, tenant_id=tenant.id, account_id=account.id, tie=tie)
    else:
        for user in ("1", "2"):
            await _hold(db_session, tenant.id, user, (EMAIL, "same@example.com"))
    await _hold(db_session, tenant.id, "3", (EMAIL, "same@example.com"), (GITHUB, "42"))
    await _hold(db_session, other.id, "3", (EMAIL, "same@example.com"))
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert preview.pending_identity_links.count == report.db.pending_identity_links
    assert report.db.pending_identity_links == (1 if on_account else 3), "each row once"
    assert await _held(db_session, other.id, "3") == {EMAIL: "same@example.com"}
    second = await _first_message(db_session, tenant.id, "3")
    assert await _links(db_session, second) == {GITHUB: "42"}


async def test_an_erased_github_sign_in_does_not_come_back_through_a_second_chat_id(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A sign-in made after the copy migration has no row in `account_external_ids`."""
    tenant = await make_tenant(db_session)
    account = await _first_message(db_session, tenant.id, "1")
    await _github_link(db_session, account, 42)
    await _hold(db_session, tenant.id, "2", (GITHUB, "42"))
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account
    )

    assert (preview.pending_identity_links.count, report.db.pending_identity_links) == (1, 1)
    second = await _first_message(db_session, tenant.id, "2")
    assert await _links(db_session, second) == {}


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
    assert await _held(db_session, tenant.id, "730000000000000002") == {EMAIL: "b@x"}
    assert await store.delete_for_account(db_session, account_id=account.id) == 1
    assert await store.delete_pending_for_platform_user(db_session, **who) == 1
    assert await store.count_for_account(db_session, account_id=account.id) == 0
    assert await _held(db_session, tenant.id, "730000000000000002") == {}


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


async def test_github_identity_prefers_a_personal_sign_in_over_an_admin_pairing(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        tie=ExternalId(GITHUB, "77", store.IMPORTED, "old-login"),
    )
    await _github_link(db_session, account.id, 88)
    answer = await github_person_identity.resolve(db_session, account_id=account.id, now=NOW)
    assert answer is not None
    assert (answer.github_user_id, answer.route) == (88, "own_sign_in")


async def test_pairing_name_comes_from_the_same_row_as_its_number(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        tie=ExternalId(GITHUB, "889", store.IMPORTED, "old-login"),
    )
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        tie=ExternalId(store.GITHUB_PAIRING, "888", "admin", None),
    )
    answer = await github_person_identity.resolve(db_session, account_id=account.id)
    assert answer is not None and (answer.github_user_id, answer.login) == (888, None)


async def test_github_identity_routes_and_unlink_use_real_rows(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    only_pair = await make_account(db_session, tenant=tenant)
    both = await make_account(db_session, tenant=tenant)
    broken_same = await make_account(db_session, tenant=tenant)
    broken_other = await make_account(db_session, tenant=tenant)
    expired_other = await make_account(db_session, tenant=tenant)
    for account, number in (
        (only_pair, 81),
        (both, 82),
        (broken_same, 83),
        (broken_other, 84),
        (expired_other, 85),
    ):
        await github_person_identity.pair(
            db_session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            platform_user_id=str(number),
            github_user_id=number,
            login=f"user{number}",
            made_by=admin.id,
        )
    await _github_link(db_session, both.id, 92)
    await _github_link(db_session, broken_same.id, 83, status="broken")
    await _github_link(db_session, broken_other.id, 94, status="broken")
    await _github_link(db_session, expired_other.id, 95)
    await db_session.execute(
        update(GitHubUserLink)
        .where(GitHubUserLink.github_user_id == 95)
        .values(refresh_expires_at=NOW)
    )
    expected = (
        (only_pair, 81, "pairing", "active"),
        (both, 92, "own_sign_in", "active"),
        (broken_same, 83, "pairing", "active"),
        (broken_other, 94, "own_sign_in", "broken"),
        (expired_other, 95, "own_sign_in", "broken"),
    )
    for account, number, route, status in expected:
        answer = await github_person_identity.resolve(
            db_session,
            account_id=account.id,
            now=NOW + timedelta(days=1) if account.id == expired_other.id else NOW,
        )
        assert answer is not None
        assert (answer.github_user_id, answer.route, answer.status) == (number, route, status)
    assert await github_links.account_link_is_broken(db_session, account_id=broken_same.id)
    assert await github_links.unlink_account(db_session, account_id=both.id) == 92
    answer = await github_person_identity.resolve(db_session, account_id=both.id, now=NOW)
    assert answer is not None and (answer.github_user_id, answer.route) == (82, "pairing")
    assert await github_links.unlink_account(db_session, account_id=only_pair.id) is None
    assert await github_person_identity.unpair(db_session, account_id=only_pair.id)
    assert await github_person_identity.resolve(db_session, account_id=only_pair.id) is None


async def test_github_pending_pairing_and_admin_erasure(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=None,
        platform="discord",
        platform_user_id="730000000000000011",
        github_user_id=111,
        login="old-name",
        made_by=admin.id,
    )
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="730000000000000011"
    )
    answer = await github_person_identity.resolve(db_session, account_id=principal.account_id)
    assert answer is not None and (answer.github_user_id, answer.login) == (111, "old-name")
    await db_session.execute(delete(Account).where(Account.id == admin.id))
    await db_session.flush()
    pairings = await github_person_identity.list_pairings(db_session, tenant_id=tenant.id)
    assert len(pairings) == 1 and pairings[0].made_by is None
    assert (
        await github_person_identity.resolve(db_session, account_id=principal.account_id)
    ) == answer


async def test_pair_uses_account_created_after_the_cli_lookup(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    assert (
        await github_person_identity.pair_target(
            db_session,
            tenant_id=tenant.id,
            account_id=None,
            platform="discord",
            platform_user_id="new-person",
        )
        is None
    )
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="new-person",
        tenant=tenant,
        account=person,
    )
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=None,
        platform="discord",
        platform_user_id="new-person",
        github_user_id=679,
        login="new-person-gh",
        made_by=admin.id,
    )
    answer = await github_person_identity.resolve(db_session, account_id=person.id)
    assert answer is not None and (answer.github_user_id, answer.route) == (679, "pairing")
    assert not await store.held(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="new-person",
    )


async def test_pending_pairing_lands_before_an_imported_github_tie(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    for kind, number in ((GITHUB, "777"), (store.GITHUB_PAIRING, "999")):
        await store.hold(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="person",
            tie=ExternalId(kind, number, store.IMPORTED),
        )
    assert (
        await store.apply_pending(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="person",
            account_id=account.id,
        )
        == 1
    )
    answer = await github_person_identity.resolve(db_session, account_id=account.id)
    assert answer is not None and answer.github_user_id == 999
    assert await store.get(db_session, account_id=account.id, kind=GITHUB) is None
    assert not await store.held(
        db_session, tenant_id=tenant.id, platform="discord", platform_user_id="person"
    ), "an imported tie displaced by a pairing must not stay pending"


@pytest.mark.parametrize(
    "holder", ("imported", "pairing", "sign_in", "pending_imported", "pending_pairing")
)
async def test_pair_refuses_every_other_github_holder(
    db_session: AsyncSession, holder: str
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    if holder == "sign_in":
        await _github_link(db_session, ana.id, 671)
    elif holder.startswith("pending"):
        kind = GITHUB if holder == "pending_imported" else store.GITHUB_PAIRING
        await store.hold(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="ana",
            tie=ExternalId(kind, "671", store.IMPORTED),
        )
    else:
        kind = GITHUB if holder == "imported" else store.GITHUB_PAIRING
        await store.link(
            db_session,
            tenant_id=tenant.id,
            account_id=ana.id,
            tie=ExternalId(kind, "671", store.IMPORTED),
        )
    with pytest.raises(github_person_identity.GitHubNumberHeld, match="already held"):
        await github_person_identity.pair(
            db_session,
            tenant_id=tenant.id,
            account_id=ben.id,
            platform="discord",
            platform_user_id="ben",
            github_user_id=671,
            login="ana-gh",
            made_by=ana.id,
        )
    assert await github_person_identity.resolve(db_session, account_id=ben.id) is None


@pytest.mark.parametrize(
    "holder_source,pending_kind",
    (
        (GITHUB, store.GITHUB_PAIRING),
        (store.GITHUB_PAIRING, GITHUB),
        ("sign_in", store.GITHUB_PAIRING),
        ("pending_github", store.GITHUB_PAIRING),
        ("pending_github_pairing", GITHUB),
    ),
)
async def test_pending_github_cross_kind_conflict_stays_held(
    db_session: AsyncSession, holder_source: str, pending_kind: str
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    if holder_source == "sign_in":
        await _github_link(db_session, ana.id, 672)
    elif holder_source.startswith("pending_"):
        kind = holder_source.removeprefix("pending_")
        await store.hold(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="ana",
            tie=ExternalId(kind, "672", store.IMPORTED),
        )
    else:
        await store.link(
            db_session,
            tenant_id=tenant.id,
            account_id=ana.id,
            tie=ExternalId(holder_source, "672", store.IMPORTED),
        )
    await store.hold(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="ben",
        tie=ExternalId(pending_kind, "672", store.IMPORTED),
    )
    assert (
        await store.apply_pending(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="ben",
            account_id=ben.id,
        )
        == 0
    )
    assert await github_person_identity.resolve(db_session, account_id=ben.id) is None
    assert (
        len(
            await store.held(
                db_session,
                tenant_id=tenant.id,
                platform="discord",
                platform_user_id="ben",
            )
        )
        == 1
    )


@pytest.mark.parametrize("kind", (GITHUB, store.GITHUB_PAIRING))
async def test_personal_sign_in_refuses_another_persons_github_number(
    db_session: AsyncSession,
    kind: str,
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="ben",
        tenant=tenant,
        account=ben,
    )
    await store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=ana.id,
        tie=ExternalId(kind, "676", store.IMPORTED),
    )
    with pytest.raises(github_person_identity.GitHubNumberHeld):
        await github_links.save_verified_link(
            db_session,
            intent_account_id=ben.id,
            platform="discord",
            platform_user_id="ben",
            github_user_id=676,
            login="ana-gh",
            access_token="a",
            refresh_token="r",
            expires_in=3600,
            refresh_expires_in=7200,
            fernet=MultiFernet([Fernet(Fernet.generate_key())]),
        )
    assert await github_person_identity.resolve(db_session, account_id=ben.id) is None


async def test_personal_sign_in_accepts_the_persons_own_pairing_number(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="person",
        tenant=tenant,
        account=person,
    )
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=person.id,
        platform="discord",
        platform_user_id="person",
        github_user_id=678,
        login="person-gh",
        made_by=person.id,
    )
    await github_links.save_verified_link(
        db_session,
        intent_account_id=person.id,
        platform="discord",
        platform_user_id="person",
        github_user_id=678,
        login="person-gh",
        access_token="a",
        refresh_token="r",
        expires_in=3600,
        refresh_expires_in=7200,
        fernet=MultiFernet([Fernet(Fernet.generate_key())]),
    )
    answer = await github_person_identity.resolve(db_session, account_id=person.id)
    assert answer is not None and (answer.github_user_id, answer.route) == (678, "own_sign_in")
    assert len(await github_person_identity.list_pairings(db_session, tenant_id=tenant.id)) == 1


@pytest.mark.parametrize("other_state", ("held", "archived"))
async def test_personal_sign_in_skips_an_ineligible_second_workspace(
    db_session: AsyncSession,
    other_state: str,
) -> None:
    first = await make_tenant(db_session)
    second = await make_tenant(db_session)
    person = await make_account(db_session, tenant=first)
    second_account = await make_account(db_session, tenant=second)
    for tenant, account in ((first, person), (second, second_account)):
        await make_platform_principal(
            db_session,
            platform="discord",
            external_id="same-chat-user",
            tenant=tenant,
            account=account,
        )
    if other_state == "held":
        holder = await make_account(db_session, tenant=second)
        await store.link(
            db_session,
            tenant_id=second.id,
            account_id=holder.id,
            tie=ExternalId(store.GITHUB_PAIRING, "680", "admin"),
        )
    else:
        second_row = await db_session.get(Tenant, second.id)
        assert second_row is not None
        second_row.archived_at = datetime.now(UTC)
        await db_session.flush()
    await github_links.save_verified_link(
        db_session,
        intent_account_id=person.id,
        platform="discord",
        platform_user_id="same-chat-user",
        github_user_id=680,
        login="person-gh",
        access_token="a",
        refresh_token="r",
        expires_in=3600,
        refresh_expires_in=7200,
        fernet=MultiFernet([Fernet(Fernet.generate_key())]),
    )
    answer = await github_person_identity.resolve(db_session, account_id=person.id)
    assert answer is not None and (answer.github_user_id, answer.route) == (680, "own_sign_in")
    assert await db_session.get(AccountGitHubLink, second_account.id) is None


async def test_unpair_removes_attached_and_pending_for_one_person(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="person",
        tenant=tenant,
        account=person,
    )
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=person.id,
        platform="discord",
        platform_user_id="person",
        github_user_id=673,
        login="person-gh",
        made_by=person.id,
    )
    await store.hold(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="person",
        tie=ExternalId(GITHUB, "674", store.IMPORTED),
    )
    assert await github_person_identity.unpair_person(
        db_session,
        tenant_id=tenant.id,
        account_id=person.id,
        platform="discord",
        platform_user_id="person",
    )
    assert await github_person_identity.resolve(db_session, account_id=person.id) is None
    assert not await store.held(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="person",
    )


async def test_personal_sign_in_erasure_clears_pending_pairing_kind(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await _github_link(db_session, person.id, 675)
    await store.hold(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="second-chat-id",
        tie=ExternalId(store.GITHUB_PAIRING, "675", store.IMPORTED),
    )
    assert await store.count_pending_for_account(db_session, account_id=person.id) == 1
    assert await store.delete_pending_for_account(db_session, account_id=person.id) == 1
    assert not await store.held(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="second-chat-id",
    )


@pytest.mark.parametrize(
    "first_kind,second_kind",
    (
        (GITHUB, store.GITHUB_PAIRING),
        (store.GITHUB_PAIRING, GITHUB),
    ),
)
async def test_chat_user_erasure_clears_pending_github_across_kinds(
    db_session: AsyncSession,
    first_kind: str,
    second_kind: str,
) -> None:
    tenant = await make_tenant(db_session)
    for user, kind in (("first", first_kind), ("second", second_kind)):
        await store.hold(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id=user,
            tie=ExternalId(kind, "677", store.IMPORTED),
        )
    assert (
        await store.delete_pending_for_platform_user(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="first",
        )
        == 2
    )
    assert not await store.held(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="second",
    )


async def test_pair_target_requires_home_member_and_live_workspace(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="member",
        tenant=tenant,
        account=person,
    )
    for wrong in ("slack", "Discord"):
        with pytest.raises(ValueError, match="chat platform"):
            await github_person_identity.pair_target(
                db_session,
                tenant_id=tenant.id,
                account_id=None,
                platform=wrong,
                platform_user_id="member",
            )
    await mark_principal_foreign(db_session, account_id=person.id)
    for account_id, platform, user in ((person.id, None, None), (None, "discord", "member")):
        with pytest.raises(ValueError, match="another organisation"):
            await github_person_identity.pair_target(
                db_session,
                tenant_id=tenant.id,
                account_id=account_id,
                platform=platform,
                platform_user_id=user,
            )
    await db_session.execute(
        text("UPDATE tenants SET archived_at = now() WHERE id = :tenant"), {"tenant": tenant.id}
    )
    await db_session.refresh(await db_session.get(Tenant, tenant.id))
    with pytest.raises(ValueError, match="not active"):
        await github_person_identity.pair_target(
            db_session,
            tenant_id=tenant.id,
            account_id=None,
            platform="discord",
            platform_user_id="member",
        )


async def test_username_lookup_keeps_the_number_when_the_login_changes() -> None:
    users = GitHubUsers(
        logins={111: "new-name", 222: "new-owner-of-old-name"},
        installations={},
        permissions={},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(users)) as http:
        assert await github_person_identity.lookup_username(
            http, username="@NEW-NAME", app_token="app-token"
        ) == (111, "new-name")
        with pytest.raises(ValueError, match="not found"):
            await github_person_identity.lookup_username(
                http, username="old-name", app_token="app-token"
            )


async def test_a_taken_username_does_not_move_a_pairing(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    person = await make_account(db_session, tenant=tenant)
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=person.id,
        platform="discord",
        platform_user_id="person",
        github_user_id=111,
        login="old-name",
        made_by=admin.id,
    )
    users = GitHubUsers(
        logins={111: "new-name", 222: "old-name"},
        installations={},
        permissions={},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(users)) as http:
        assert await github_person_identity.lookup_username(
            http, username="old-name", app_token="app-token"
        ) == (222, "old-name")
    answer = await github_person_identity.resolve(db_session, account_id=person.id)
    assert answer is not None and (answer.github_user_id, answer.login) == (111, "old-name")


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
    assert await store.copy_github_links(db_session) == 0, "rotation already copied the tokens"
    assert (await _github_ties(db_session))[ana.id][4:7] == (4, 2, b"sealed-access-2")
    tenant_accounts = select(Account.id).where(Account.tenant_id == first.id)
    assert await store.remove_github_ties(db_session, account_ids=tenant_accounts) == 1
    assert ana.id not in await _github_ties(db_session), "as a retiring workspace removes them"


async def test_live_github_copy_statements_are_scoped_to_affected_accounts(
    db_session: AsyncSession,
) -> None:
    first, second = await make_tenant(db_session), await make_tenant(db_session)
    ana = await make_account(db_session, tenant=first)
    ben = await make_account(db_session, tenant=second)
    await _github_link(db_session, ana.id, 9011)
    await _github_link(db_session, ben.id, 9012)
    await store.copy_github_links(db_session)
    statements: list[str] = []

    def capture(
        _conn: Connection,
        _cursor: object,
        statement: str,
        _params: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        if "account_external_ids" in statement:
            statements.append(statement)

    connection = (await db_session.connection()).sync_connection
    event.listen(connection, "before_cursor_execute", capture)
    try:
        await store.copy_github_links(db_session, account_ids=[ana.id])
    finally:
        event.remove(connection, "before_cursor_execute", capture)
    assert len(statements) == 3
    assert all("ANY(CAST(" in statement for statement in statements)
    assert (await _github_ties(db_session))[ben.id][0] == "9012"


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
    signed_in = await github_person_identity.resolve(db_session, account_id=dana.id)
    assert signed_in is not None and signed_in.github_user_id == 8801
    assert await store.copy_github_links(db_session) == 0, "a second run changes nothing"
    assert (await _github_ties(db_session))[carl.id][:3] == ("77", None, store.IMPORTED)

    # A personal unlink cannot remove an administrator's older pairing.
    assert await github_links.unlink_account(db_session, account_id=carl.id) is None
    assert await github_links.unlink_account(db_session, account_id=dana.id) == 8801
    paired = await github_person_identity.resolve(db_session, account_id=dana.id)
    assert paired is not None and (paired.github_user_id, paired.route) == (88, "pairing")
    assert carl.id in await _github_ties(db_session)
    await store.copy_github_links(db_session)
    assert carl.id in await _github_ties(db_session), "the copy keeps the pairing"
    assert await github_links.unlink_account(db_session, account_id=carl.id) is None
    assert await github_person_identity.unpair(db_session, account_id=carl.id)
    assert await github_person_identity.resolve(db_session, account_id=carl.id) is None


def test_a_value_has_one_spelling_per_kind() -> None:
    assert store.normal_value(EMAIL, " Ana@Example.COM ") == "ana@example.com"
    assert store.normal_value(GITHUB, "0505") == store.normal_value(GITHUB, "+505") == "505"
    assert store.normal_value(store.GITHUB_PAIRING, "0505") == "505"
    for bad in ("", "-5", "0", "5 5", "1e3", str(store.GITHUB_MAX + 1)):
        with pytest.raises(ValueError):
            store.normal_value(GITHUB, bad)
        with pytest.raises(ValueError):
            store.normal_value(store.GITHUB_PAIRING, bad)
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
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        platform_user_id="730000000000000005",
        github_user_id=15,
        login="account-15",
        made_by=account.id,
    )
    db_session.add(
        GitHubAccessQueue(tenant_id=tenant.id, account_id=account.id, repo_id=100, wanted_at=NOW)
    )
    held = {"tenant_id": tenant.id, "platform": "discord"}
    await store.hold(
        db_session, **held, platform_user_id="730000000000000005", tie=ExternalId(GITHUB, "1", "x")
    )
    for kind in (GITHUB, store.GITHUB_PAIRING):
        await store.hold(
            db_session,
            **held,
            platform_user_id="730000000000000005",
            tie=ExternalId(kind, "15", store.IMPORTED),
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
    assert (preview.account_external_ids.count, preview.pending_identity_links.count) == (2, 2)
    assert (report.account_external_ids, report.pending_identity_links) == (2, 2)
    assert report.github_user_access == 1
    assert await _held(db_session, tenant.id, "730000000000000005") == {}
    assert await _held(db_session, tenant.id, "730000000000000006") == {GITHUB: "2"}, (
        "another person's held tie stays"
    )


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


def _tie(tenant_id: uuid.UUID, account: uuid.UUID, value: str, **fields: str) -> AccountExternalId:
    return AccountExternalId(
        **{
            "tenant_id": tenant_id,
            "account_id": account,
            "kind": EMAIL,
            "value": value,
            "how": store.IMPORTED,
            "platform": "discord",
            "platform_user_id": f"u-{value.split('@')[0].lower()}",
            "status": "active",
        }
        | fields
    )


async def test_company_emails_list_what_personal_email_reads_for_every_account(
    db_session: AsyncSession,
) -> None:
    """Each case is an account whose tie `personal_email` accepts, refuses or does not see;
    the listing holds exactly the ones it accepts, under their chat user."""
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session)
    cases: dict[str, dict[str, str]] = {
        "allowed": {},
        "removed": {},
        "other_how": {"how": "admin"},
        "broken": {"status": "broken"},
        "wrong_platform": {"platform": "cli"},
        "wrong_user": {"platform_user_id": "someone-else"},
        "odd_spelling": {"value": "Odd_Spelling@example.com"},
        "malformed": {"value": "malformed"},
        "taken": {},
        "alone_in_another_workspace": {},
    }
    accounts: dict[str, uuid.UUID] = {}
    for name, fields in cases.items():
        account = await make_account(db_session, tenant=tenant)
        accounts[name] = account.id
        await make_platform_principal(
            db_session, platform="discord", external_id=f"u-{name}", tenant=tenant, account=account
        )
        if name == "removed":
            continue
        value = fields.get("value", f"{name}@example.com")
        tie = {"platform_user_id": f"u-{name}"} | {k: v for k, v in fields.items() if k != "value"}
        db_session.add(_tie(tenant.id, account.id, value, **tie))
    # Two accounts share one address, the second's tie made another way; a third's twin
    # is in another workspace and competes with no one.
    twin = await make_account(db_session, tenant=tenant)
    db_session.add(_tie(tenant.id, twin.id, "TAKEN@example.com", how="admin"))
    stranger = await make_account(db_session, tenant=other)
    db_session.add(_tie(other.id, stranger.id, "alone_in_another_workspace@example.com"))
    await db_session.flush()

    listed = await store.company_emails(db_session, tenant_id=tenant.id)

    read: dict[str, str] = {}
    for name, account_id in accounts.items():
        try:
            email = await store.personal_email(
                db_session, tenant_id=tenant.id, account_id=account_id, platform_user_id=f"u-{name}"
            )
        except store.PersonalEmailUnreadable:
            continue  # a tie it cannot read is left out
        if email is not None:
            read[email] = f"u-{name}"
    assert listed == read, "the listing and `personal_email` read the same ties"
    assert listed == {
        "allowed@example.com": "u-allowed",
        "alone_in_another_workspace@example.com": "u-alone_in_another_workspace",
    }, "the rest are refused, unseen or contradict themselves"
    await store.unlink(db_session, account_id=twin.id, kind=EMAIL)
    again = await store.company_emails(db_session, tenant_id=tenant.id)
    assert again["taken@example.com"] == "u-taken", "a removed competing tie frees the address"


async def test_company_emails_add_the_ties_an_import_holds_and_drop_an_address_two_people_hold(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="u-linked", tenant=tenant, account=account
    )
    db_session.add(_tie(tenant.id, account.id, "linked@example.com", platform_user_id="u-linked"))
    twin = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="u-twin", tenant=tenant, account=twin
    )
    db_session.add(_tie(tenant.id, twin.id, "twin@example.com", platform_user_id="u-twin"))

    async def hold(
        user: str, value: str, *, how: str = store.IMPORTED, platform: str = "discord"
    ) -> None:
        await store.hold(
            db_session,
            tenant_id=tenant.id,
            platform=platform,
            platform_user_id=user,
            tie=ExternalId(EMAIL, value, how),
        )

    await hold("u-held", "held@example.com")
    await hold("u-held-and-linked", "linked@example.com")  # an account holds it too
    await hold("u-a", "both@example.com")
    await hold("u-b", "both@example.com")  # two chat users hold it
    await hold("u-odd", "Odd@example.com")  # not in its one spelling
    await hold("u-admin", "admin@example.com", how="admin")
    await hold("u-slack", "slack@example.com", platform="slack")
    await store.hold(
        db_session,
        tenant_id=other.id,
        platform="discord",
        platform_user_id="u-elsewhere",
        tie=ExternalId(EMAIL, "elsewhere@example.com", store.IMPORTED),
    )
    await db_session.flush()

    listed = await store.company_emails(db_session, tenant_id=tenant.id)

    assert listed == {"held@example.com": "u-held", "twin@example.com": "u-twin"}


async def test_company_emails_take_the_same_statements_for_two_people_as_for_many(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    statements: list[str] = []
    bind = db_session.bind.sync_engine  # type: ignore[union-attr]

    def count(_conn: object, _cur: object, statement: str, *_rest: object) -> None:
        statements.append(statement)

    async def listing() -> int:
        statements.clear()
        event.listen(bind, "before_cursor_execute", count)
        try:
            await store.company_emails(db_session, tenant_id=tenant.id)
        finally:
            event.remove(bind, "before_cursor_execute", count)
        return len(statements)

    few = await listing()
    for n in range(12):
        account = await make_account(db_session, tenant=tenant)
        await make_platform_principal(
            db_session, platform="discord", external_id=f"u-{n}", tenant=tenant, account=account
        )
        db_session.add(_tie(tenant.id, account.id, f"p{n}@example.com", platform_user_id=f"u-{n}"))
        await store.hold(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id=f"h-{n}",
            tie=ExternalId(EMAIL, f"h{n}@example.com", store.IMPORTED),
        )
    await db_session.flush()
    assert await listing() == few
    assert len(await store.company_emails(db_session, tenant_id=tenant.id)) == 24
