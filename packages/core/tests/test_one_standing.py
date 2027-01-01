"""Whether a Discord person is on the team: one answer, whoever asks."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from daimon.core.artifact_pages.standing import outsider_accounts
from daimon.core.channel_audience import person_standing, requester_standing
from daimon.core.membership import Membership
from daimon.core.outside_place import place_github
from daimon.core.stores.answering import resolve_asking_person
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn_hold import RequesterOrg
from daimon.core.web_identity import principal_of, team_standing
from daimon.core.web_roles_rules import chat_standings
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from daimon.testing.outsiders import INTERNAL_ROLE, hold_audience
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

USER = "4100"


@pytest.mark.parametrize("internal_role_ids", [(INTERNAL_ROLE,), ()], ids=["roles-set", "none-set"])
@pytest.mark.parametrize(
    ("roles", "internal", "web", "chat"),
    [
        pytest.param((INTERNAL_ROLE,), True, "team", RequesterOrg.HOST, id="internal"),
        pytest.param(("9002",), False, "outside", RequesterOrg.OUTSIDER, id="guest"),
        pytest.param((), False, "outside", RequesterOrg.OUTSIDER, id="no-role"),
        pytest.param(None, None, "unknown", RequesterOrg.OUTSIDER, id="not-known"),
    ],
)
async def test_every_caller_gives_the_same_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    internal_role_ids: tuple[str, ...],
    roles: tuple[str, ...] | None,
    internal: bool | None,
    web: str,
    chat: RequesterOrg,
) -> None:
    """`audience_hold` is on. Where no internal role is set (Spaces alone let it be turned on)
    nobody is internal, whatever their roles and whether or not anything knows them."""
    if not internal_role_ids:
        internal, web, chat = False, "outside", RequesterOrg.OUTSIDER
    tenant = await make_tenant(
        db_session, platform="discord", workspace_id=str(uuid.uuid4().int % 10**17)
    )
    account = await make_account(db_session, tenant=tenant)
    person = await make_web_person(db_session, tenant=tenant, account=account)
    await make_platform_principal(
        db_session, platform="discord", external_id=USER, tenant=tenant, account=account
    )
    await hold_audience(db_session, tenant.id, internal_role_ids=internal_role_ids)
    await upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id=USER,
        is_admin=False,
        now=datetime.now(UTC),
        role_ids=roles,
    )

    asked = await resolve_asking_person(
        db_session, tenant_id=tenant.id, platform="discord", channel_id="1", user_id=USER
    )
    assert asked.person.internal is internal, "the Discord panel and who answers"
    standing = {True: "internal", False: "not_internal", None: "unknown"}[internal]
    assert await person_standing(db_session, tenant_id=tenant.id, user_id=USER) == standing
    org = await requester_standing(db_session, tenant_id=tenant.id, user_id=USER, mode="on")
    assert org is chat, "chat"
    assert (await principal_of(db_session, person, "member")).org is chat, "web chat"
    outsiders = await outsider_accounts(db_session, tenant_id=tenant.id, account_ids=[account.id])
    assert outsiders == (frozenset() if internal else {account.id}), "artifact pages"
    answer = await place_github(
        db_session, tenant_id=tenant.id, platform="discord", channel_id=None, user_id=USER
    )
    github = {
        True: ("keep", None),
        False: ("withhold", "not_internal"),
        None: ("unknown", "standing_unknown"),
    }[internal]
    assert (answer.answer, answer.reason) == github, "GitHub, outside any room"

    known = (await chat_standings(db_session, [person]))[person.id]
    reads: list[str] = []
    connection = (await db_session.connection()).sync_connection
    assert connection is not None

    def record(*call: object) -> None:
        reads.append(str(call[2]))

    async with db_session_factory() as request:  # as a web request opens its own
        event.listen(connection, "before_cursor_execute", record)
        try:
            assert await team_standing(request, person, "member", known) == web, "web set-up"
        finally:
            event.remove(connection, "before_cursor_execute", record)
    assert len(reads) == 2, f"the setting and the internal roles: {reads}"


async def test_nobody_is_looked_up_where_no_internal_role_is_set(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="g-none")
    await hold_audience(db_session, tenant.id, internal_role_ids=())
    resolver, observed = AsyncMock(), list[tuple[str, ...]]()
    resolver.resolve.return_value = Membership(is_member=True, role_ids=(INTERNAL_ROLE,))
    answer = await person_standing(
        db_session, tenant_id=tenant.id, user_id=USER, resolver=resolver, roles_read=observed
    )
    assert (answer, resolver.resolve.await_count, observed) == ("not_internal", 0, [])
