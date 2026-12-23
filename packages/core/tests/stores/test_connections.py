"""Connections: unique keys, shares and requests that stay single, tools that
wait again when they change, and what erasing an account and deleting a workspace leave."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from daimon.core._models import Tenant
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import connection_agent_people as agent_people
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, ConnectionTaken, ToolNote
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)


async def _connection(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    key: str = "docs",
    *,
    added_by: uuid.UUID | None = None,
) -> ConnectionRow:
    return await store.create_connection(
        session,
        tenant_id=tenant_id,
        key=key,
        name="Docs",
        url=f"https://{key}.example.com/mcp",
        sign_in="none",
        signed_server=None,
        added_by=added_by,
    )


async def _count(session: AsyncSession, table: str) -> int:
    return int(await session.scalar(select(func.count()).select_from(text(table))) or 0)


async def test_a_key_in_use_is_refused_and_an_address_is_not(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    first = await _connection(db_session, tenant.id)
    with pytest.raises(ConnectionTaken):
        await _connection(db_session, tenant.id)
    await store.create_connection(
        db_session,
        tenant_id=tenant.id,
        key="other",
        name="Other",
        url=first.url,
        sign_in="none",
        signed_server=None,
        added_by=None,
    )
    other = await make_tenant(db_session)
    await _connection(db_session, other.id)


async def test_a_share_asked_twice_is_one_row_approved_once(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id)
    ask = {"tenant_id": tenant.id, "connection_id": connection.id, "audience": "everyone"}
    first = await store.add_share(db_session, **ask, state="pending", requested_by=admin.id)  # type: ignore[arg-type]
    again = await store.add_share(db_session, **ask, state="pending", requested_by=None)  # type: ignore[arg-type]
    assert again.id == first.id, "the same share is one row"

    approved = await store.approve_share(
        db_session, tenant_id=tenant.id, share_id=first.id, by=admin.id, now=NOW
    )
    assert approved is not None and approved.state == "approved", "a pending share is approved"
    assert (
        await store.approve_share(
            db_session, tenant_id=tenant.id, share_id=first.id, by=admin.id, now=NOW
        )
        is None
    ), "a decided share is not decided again"
    assert [s.id for s in await store.list_shares(db_session, tenant_id=tenant.id)] == [first.id]


async def test_a_new_wording_waits_and_a_known_one_keeps_its_decision(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id)
    ids = {"tenant_id": tenant.id, "connection_id": connection.id}

    def note(name: str, digest: str) -> ToolNote:
        return ToolNote(name, digest, "read", {"description": name})

    def of(tools: list[store.ConnectionToolRow], name: str) -> dict[str, tuple[str, str | None]]:
        return {t.digest: (t.state, t.kind) for t in tools if t.name == name}

    assert await store.note_tools(
        db_session, **ids, listed=[note("find", "a"), note("save", "a")]
    ) == ["find", "save"], "both are new"
    for name in ("find", "save"):
        await store.set_tool(
            db_session, **ids, name=name, state="approved", kind="change", by=admin.id, now=NOW
        )
    assert await store.note_tools(
        db_session, **ids, listed=[note("find", "a"), note("save", "b")]
    ) == ["save"], "only the new wording waits"
    assert await store.note_tools(db_session, **ids, listed=[note("save", "a")]) == []
    tools = await store.list_tools(db_session, **ids)
    assert of(tools, "find") == {"a": ("approved", "change")}
    assert of(tools, "save") == {"a": ("approved", "change"), "b": ("waiting", "change")}, (
        "the approved wording stays; the new one takes the tool's kind"
    )

    await store.set_tool(
        db_session, **ids, name="save", state="off", kind=None, by=admin.id, now=NOW
    )
    assert await store.note_tools(db_session, **ids, listed=[note("save", "c")]) == []
    assert set(of(await store.list_tools(db_session, **ids), "save").values()) == {("off", None)}, (
        "off turns every wording off, and a new one arrives off"
    )

    for n in range(store.WORDINGS + 2):
        await store.note_tools(db_session, **ids, listed=[note("find", f"f{n}")])
    kept = of(await store.list_tools(db_session, **ids), "find")
    assert len(kept) == store.WORDINGS and kept["a"] == ("approved", "change"), (
        "a tool keeps at most WORDINGS wordings, the waiting ones going first"
    )

    with pytest.raises(Exception, match="ck_connection_tools_approved_kind"):
        async with db_session.begin_nested():
            await store.set_tool(
                db_session, **ids, name="find", state="approved", kind=None, by=admin.id, now=NOW
            )


async def test_one_request_is_open_per_subject_and_decided_once(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id)
    ask = {"tenant_id": tenant.id, "kind": "tools", "connection_id": connection.id}
    first = await requests.open_request(
        db_session,
        **ask,
        payload={"tools": ["find"]},
        requested_by=None,  # type: ignore[arg-type]
    )
    claimed = await requests.claim_uncarded(db_session, platform="discord", now=NOW)
    assert [r.id for r in claimed] == [first.id], "an open request is carded once"

    same = await requests.open_request(
        db_session,
        **ask,
        payload={"tools": ["find", "save"]},
        requested_by=None,  # type: ignore[arg-type]
    )
    assert same.id != first.id and same.payload == {"tools": ["find", "save"]}
    assert same.carded_at is None, "a changed request is carded again, as a new one"
    assert await requests.get_request(db_session, tenant_id=tenant.id, request_id=first.id) is None
    first = same
    assert await requests.count_pending(db_session, tenant_id=tenant.id) == 1

    decided = await requests.decide_request(
        db_session,
        tenant_id=tenant.id,
        request_id=first.id,
        state="approved",
        by=admin.id,
        now=NOW,
    )
    assert decided is not None and decided.state == "approved"
    assert (
        await requests.decide_request(
            db_session,
            tenant_id=tenant.id,
            request_id=first.id,
            state="declined",
            by=admin.id,
            now=NOW,
        )
        is None
    ), "a decided request is not decided again"
    reopened = await requests.open_request(
        db_session,
        **ask,
        payload={"tools": ["save"]},
        requested_by=None,  # type: ignore[arg-type]
    )
    assert reopened.id != first.id, "a decided request does not block a new one"


async def test_erasing_an_account_removes_what_names_it_and_keeps_the_workspace_setup(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="730000000000000021", tenant=tenant, account=ana
    )
    ben = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id, added_by=ana.id)
    shared = {"tenant_id": tenant.id, "connection_id": connection.id, "state": "approved"}
    await store.add_share(
        db_session,
        **shared,
        audience="person",
        person_id=ana.id,
        requested_by=ana.id,  # type: ignore[arg-type]
    )
    kept = await store.add_share(
        db_session,
        **shared,
        audience="person",
        person_id=ben.id,
        requested_by=ana.id,  # type: ignore[arg-type]
    )
    by_ana = {"requested_by": ana.id, "requester_platform": "discord"}
    open_one = await requests.open_request(
        db_session,
        tenant_id=tenant.id,
        kind="changes",
        connection_id=connection.id,
        payload={"changes": "allowed"},
        requester_platform_user_id="730000000000000021",
        **by_ana,
    )
    decided = await requests.open_request(
        db_session,
        tenant_id=tenant.id,
        kind="share",
        connection_id=connection.id,
        share_id=kept.id,
        payload={},
        requester_platform_user_id="730000000000000021",
        **by_ana,
    )
    await requests.decide_request(
        db_session,
        tenant_id=tenant.id,
        request_id=decided.id,
        state="approved",
        by=ben.id,
        now=NOW,
    )
    await db_session.flush()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (
        await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    ).db
    assert (preview.connection_shares.count, preview.connection_requests.count) == (1, 2)
    assert (report.connection_shares, report.connection_requests) == (1, 2)

    assert (
        await requests.get_request(db_session, tenant_id=tenant.id, request_id=open_one.id) is None
    ), "an open request of the person is deleted"
    left = await requests.get_request(db_session, tenant_id=tenant.id, request_id=decided.id)
    assert left is not None
    assert (left.requested_by, left.requester_platform, left.requester_platform_user_id) == (
        None,
        None,
        None,
    ), "a decided request loses who asked"
    assert [s.person_id for s in await store.list_shares(db_session, tenant_id=tenant.id)] == [
        ben.id
    ], "the share made to the person is deleted"
    still = await store.get_connection(db_session, tenant_id=tenant.id, connection_id=connection.id)
    assert still is not None and still.added_by is None, "the connection stays, unowned"


async def test_a_person_sign_in_held_by_a_connection_is_erased_with_the_person(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.stores import connector_tokens

    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id)
    await connector_tokens.upsert_connector_token(
        db_session,
        tenant_id=tenant.id,
        account_id=ana.id,
        agent_id=connection.id,
        server_url=connection.url,
        access_token_encrypted=b"x",
        refresh_token_encrypted=None,
        token_endpoint="https://auth.example.com/token",
        client_id="client",
        client_secret_encrypted=None,
        token_endpoint_auth_method="none",
        scope=None,
        resource=None,
        expires_at=None,
        refresh_owner="daimon",
        now=NOW,
    )
    await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    assert await _count(db_session, "connector_tokens") == 0, "the sign-in goes with the person"


async def test_deleting_a_workspace_removes_its_connections(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id)
    share = await store.add_share(
        db_session,
        tenant_id=tenant.id,
        connection_id=connection.id,
        audience="everyone",
        state="pending",
        requested_by=admin.id,
    )
    await store.give_agent(
        db_session,
        tenant_id=tenant.id,
        connection_id=connection.id,
        agent_id="agent_1",
        name="docs",
        given_by=admin.id,
    )
    await agent_people.allow(
        db_session,
        tenant_id=tenant.id,
        connection_id=connection.id,
        agent_id="agent_1",
        account_id=admin.id,
    )
    await store.note_skills(
        db_session,
        tenant_id=tenant.id,
        connection_id=connection.id,
        listed=[store.SkillNote("skill://a", "A", "d")],
    )
    await requests.open_request(
        db_session,
        tenant_id=tenant.id,
        kind="share",
        connection_id=connection.id,
        share_id=share.id,
        payload={},
        requested_by=admin.id,
    )
    await store.note_tools(
        db_session,
        tenant_id=tenant.id,
        connection_id=connection.id,
        listed=[ToolNote("find", "a", "read", {})],
    )
    await db_session.flush()

    await db_session.execute(delete(Tenant).where(Tenant.id == tenant.id))
    for table in (
        "connections",
        "connection_shares",
        "connection_tools",
        "connection_skills",
        "connection_agents",
        "connection_agent_people",
        "connection_requests",
        "connection_consents",
    ):
        assert await _count(db_session, table) == 0, f"{table} goes with the workspace"
