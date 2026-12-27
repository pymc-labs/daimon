"""The channels where the move lets an agent go on using a connection, and what a task's owner was
asked: whose each is, and how each ends."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime

from daimon.core._models import Account, ConnectionConsent
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import (
    connection_approvals,
    connection_consents,
    connection_run_asks,
    routines,
    watches,
    workflows,
)
from daimon.core.stores import connections as connection_store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import AccountRow, TenantRow
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
)
from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)


def _channel(tenant: TenantRow, who: AccountRow | None, place: str = "c1") -> ConsentKey:
    return ConsentKey(tenant.id, who.id if who else None, "agent_1", "discord", place)


async def _connection(session: AsyncSession, tenant: TenantRow, key: str = "docs") -> ConnectionRow:
    return await connection_store.create_connection(
        session,
        tenant_id=tenant.id,
        key=key,
        name=key,
        url=f"https://{key}.example.com/mcp",
        sign_in="none",
        signed_server=None,
        added_by=None,
    )


async def _holds(session: AsyncSession, key: ConsentKey, conn: ConnectionRow) -> bool:
    return conn.id in await connection_consents.held(session, key)


async def test_a_channel_holds_for_its_own_key_alone(db_session: AsyncSession) -> None:
    """Of another person, agent, channel, chat app or workspace it is never one, and one for
    whoever reads from outside is no team member's."""
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    docs, wiki = [await _connection(db_session, tenant, key) for key in ("docs", "wiki")]
    for key in (_channel(tenant, ana), _channel(tenant, None)):
        for _ in range(2):
            await connection_consents.allow(db_session, key, docs.id)
        assert await _holds(db_session, key, docs) and not await _holds(db_session, key, wiki)
        for other in (
            replace(key, account_id=ben.id),
            replace(key, agent_id="agent_2"),
            replace(key, platform="web"),
            replace(key, place_id="c2"),
            replace(key, tenant_id=(await make_tenant(db_session)).id),
        ):
            assert not await _holds(db_session, other, docs), f"{other} was never kept"
    kept = await db_session.scalar(select(func.count()).select_from(ConnectionConsent))
    assert kept == 2, "keeping it again keeps one, not two"


async def test_a_channel_ends_with_the_person_the_connection_and_the_agent(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    docs, wiki = [await _connection(db_session, tenant, key) for key in ("docs", "wiki")]
    held = [(_channel(tenant, who), docs) for who in (ana, ben, None)]
    held.append((_channel(tenant, ben), wiki))

    async def standing() -> list[bool]:
        db_session.expire_all()
        return [await _holds(db_session, key, conn) for key, conn in held]

    for key, conn in held:
        await connection_consents.allow(db_session, key, conn.id)
    await db_session.execute(delete(Account).where(Account.id == ana.id))
    assert await standing() == [False, True, True, True]
    await db_session.execute(text("DELETE FROM connections WHERE id = :id"), {"id": docs.id})
    assert await standing() == [False, False, False, True]
    other = replace(_channel(tenant, ben), agent_id="agent_2")
    await connection_consents.allow(db_session, other, wiki.id)
    await connection_consents.end_for_agent(db_session, tenant_id=tenant.id, agent_id="agent_1")
    assert await standing() == [False] * 4
    assert await _holds(db_session, other, wiki), "another agent keeps its own"


async def test_the_outside_switch_and_its_channels_end_with_the_share_to_everyone(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    docs = await _connection(db_session, tenant)
    assert not docs.outside, "off until an admin turns it on"
    ids = {"tenant_id": tenant.id, "connection_id": docs.id}
    everyone = await connection_store.add_share(
        db_session, **ids, audience="everyone", requested_by=None
    )

    async def outside() -> bool:
        found = await connection_store.get_connection(db_session, **ids)
        assert found is not None
        return found.outside

    channel = _channel(tenant, None)
    for turn_off in ("switch", "share"):
        await connection_store.set_outside(db_session, **ids, outside=True)
        await connection_consents.allow(db_session, channel, docs.id)
        assert await outside()
        if turn_off == "switch":
            await connection_store.set_outside(db_session, **ids, outside=False)
        else:
            await connection_store.drop_share(db_session, tenant_id=tenant.id, share_id=everyone.id)
        assert not await outside() and not await _holds(db_session, channel, docs), turn_off


async def _ask(
    session: AsyncSession, who: AccountRow, conn: ConnectionRow, kind: str, place: str
) -> bool:
    return await connection_run_asks.open_ask(
        session, tenant_id=conn.tenant_id, account_id=who.id, agent_id="agent_1",
        kind=kind, place_id=place, connection_id=conn.id,  # type: ignore[arg-type]
    )  # fmt: skip


async def test_an_owner_is_asked_once_for_a_connection_whatever_task_needs_it(
    db_session: AsyncSession,
) -> None:
    """Not again while it waits or after a not now, but again once they stopped it."""
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    docs, wiki = [await _connection(db_session, tenant, key) for key in ("docs", "wiki")]
    assert await _ask(db_session, ana, docs, "routine", "r1")
    assert not await _ask(db_session, ana, docs, "workflow", "w1"), "it waits for them"
    assert await _ask(db_session, ana, wiki, "routine", "r1"), "another connection"
    assert await _ask(db_session, ben, docs, "routine", "r2"), "another person"
    [ask, _] = await connection_run_asks.list_for_task(db_session, kind="routine", place_id="r1")
    await connection_run_asks.decline(db_session, ask.id)
    assert not await _ask(db_session, ana, docs, "workflow", "w1"), "they said not now"
    yes = {"account_id": ana.id, "connection_id": docs.id}
    await connection_approvals.approve(db_session, tenant_id=tenant.id, **yes)
    await connection_approvals.stop(db_session, **yes)
    assert await _ask(db_session, ana, docs, "workflow", "w1"), "stopped, so asked again"


async def test_what_a_task_asked_goes_with_the_task(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    routine = await make_routine(db_session, tenant=tenant)
    flow = await workflows.create_workflow(
        db_session, tenant_id=tenant.id, owner_account_id=ana.id, name="flow", spec={}
    )
    tasks = {"routine": str(routine.id), "workflow": str(flow.id), "watch": str(uuid.uuid4())}
    for kind, place in (*tasks.items(), ("routine", "kept")):
        conn = await _connection(db_session, tenant, f"{kind}-{place[:4]}")
        await _ask(db_session, ana, conn, kind, place)

    await routines.delete_routine(db_session, routine.id, tenant_id=tenant.id)
    await workflows.delete_workflow(db_session, tenant_id=tenant.id, workflow_id=flow.id)
    await watches.delete_watch(db_session, uuid.UUID(tasks["watch"]), now=NOW)
    for kind, place in tasks.items():
        assert not await connection_run_asks.list_for_task(db_session, kind=kind, place_id=place)  # type: ignore[arg-type]
    assert await connection_run_asks.list_for_task(db_session, kind="routine", place_id="kept")


async def test_erasure_takes_the_persons_own_and_not_the_channel_of_no_one(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    await make_platform_principal(
        db_session, platform="discord", external_id="730000000000000021", tenant=tenant, account=ana
    )
    docs = await _connection(db_session, tenant)
    keys = [_channel(tenant, who) for who in (ana, ben, None)]
    for key in keys:
        await connection_consents.allow(db_session, key, docs.id)
    await db_session.flush()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (
        await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    ).db
    assert (preview.connection_consents.count, report.connection_consents) == (1, 1)
    assert [await _holds(db_session, key, docs) for key in keys] == [False, True, True]


async def test_leaving_one_workspace_keeps_what_the_person_has_in_another(
    db_session: AsyncSession,
) -> None:
    left, kept = [await make_tenant(db_session) for _ in range(2)]
    ana = await make_account(db_session, tenant=left)
    for tenant in (left, kept):
        docs = await _connection(db_session, tenant)
        ids = {"tenant_id": tenant.id, "connection_id": docs.id}
        await connection_consents.allow(db_session, _channel(tenant, ana), docs.id)
        await connection_approvals.approve(db_session, **ids, account_id=ana.id)
        await connection_store.add_share(
            db_session, **ids, audience="person", person_id=ana.id, requested_by=None
        )

    async def has(tenant: TenantRow) -> list[int]:
        shares = await connection_store.list_shares(db_session, tenant_id=tenant.id)
        return [
            len(await connection_consents.list_people(db_session, tenant_id=tenant.id)),
            len(await connection_approvals.list_people(db_session, tenant_id=tenant.id)),
            len([s for s in shares if s.person_id == ana.id]),
        ]

    ids = {"account_id": ana.id, "tenant_id": left.id}
    await connection_consents.delete_for_account(db_session, **ids)
    await connection_approvals.delete_for_account(db_session, **ids)
    await connection_store.delete_shares_for_account(db_session, **ids)
    assert (await has(left), await has(kept)) == ([0, 0, 0], [1, 1, 1])
