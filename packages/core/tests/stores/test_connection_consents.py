"""A person's yes to one agent in one place, of each kind, and how each ends."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, get_args

import pytest
from daimon.core._models import CONSENT_PLACES, Account, ConnectionConsent
from daimon.core.connections import standing
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import (
    connection_consents,
    connection_run_asks,
    routines,
    watches,
    workflows,
)
from daimon.core.stores import connections as connection_store
from daimon.core.stores.connection_consents import ConsentKey, PlaceKind, allow
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import AccountRow, FeatureTarget, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
    make_thread_session,
)
from sqlalchemy import delete, func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime.now(UTC)


async def is_allowed(session: AsyncSession, key: ConsentKey, *, now: datetime) -> bool:
    """Whether a yes for the connection of `key`, or for all, stands at `now`."""
    held = await connection_consents.held(session, key, now=now)
    return key.connection_id in held or (key.account_id is not None and None in held)


async def test_a_yes_holds_for_its_own_key_alone_and_ends_for_each_reason(
    db_session: AsyncSession,
) -> None:
    """Claim 14, then each end: 24 hours, a newer session, a block."""
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    key = ConsentKey(tenant.id, ana.id, "agent_1", "discord", "t1")
    now = datetime.now(UTC)
    await allow(db_session, key)
    assert await is_allowed(db_session, key, now=now)
    for other in (
        replace(key, account_id=ben.id),
        replace(key, agent_id="agent_2"),
        replace(key, platform="web"),
        replace(key, place_id="t2"),
        replace(key, tenant_id=(await make_tenant(db_session)).id),
    ):
        assert not await is_allowed(db_session, other, now=now), f"{other} was never allowed"

    assert await is_allowed(db_session, key, now=now + timedelta(hours=23))
    assert not await is_allowed(db_session, key, now=now + timedelta(hours=25)), "a day passed"

    session = {"tenant": tenant, "account": ana}
    await make_thread_session(
        db_session, **session, thread_id="t1", created_at=now - timedelta(hours=1)
    )
    assert await is_allowed(db_session, key, now=now), "the session it was given in"
    fresh = replace(key, place_id="t3")
    await allow(db_session, fresh)
    await make_thread_session(
        db_session, **session, thread_id="t3", created_at=now + timedelta(minutes=5)
    )
    assert not await is_allowed(db_session, fresh, now=now), "the conversation started over"

    other_agent = replace(key, agent_id="agent_2")
    await allow(db_session, other_agent)
    for value, holds in (("ask", True), ("on", True), ("off", False)):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id="agent_1"),
            key="agent_connections",
            value=value,
            set_by=None,
            surface="cli",
        )
        assert await is_allowed(db_session, key, now=now) is holds, f"after {value}"
    assert await is_allowed(db_session, other_agent, now=now), "another agent's block"


@pytest.mark.parametrize("blank", ["agent_id", "platform", "place_id"])
async def test_a_key_with_a_part_missing_is_refused(db_session: AsyncSession, blank: str) -> None:
    tenant = await make_tenant(db_session)
    key = ConsentKey(tenant.id, tenant.id, "agent_1", "discord", "t1")
    with pytest.raises(ValueError, match="names its agent"):
        replace(key, **{blank: ""})  # type: ignore[arg-type]


async def test_erasure_shows_and_deletes_the_persons_own(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    await make_platform_principal(
        db_session, platform="discord", external_id="730000000000000021", tenant=tenant, account=ana
    )
    keys = [ConsentKey(tenant.id, who.id, "agent_1", "discord", "t1") for who in (ana, ben)]
    for key in keys:
        await allow(db_session, key)
    await db_session.flush()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (
        await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    ).db
    assert (preview.connection_consents.count, report.connection_consents) == (1, 1)
    now = datetime.now(UTC)
    assert [await is_allowed(db_session, key, now=now) for key in keys] == [False, True]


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


async def _held(session: AsyncSession) -> int:
    return int(await session.scalar(select(func.count()).select_from(ConnectionConsent)) or 0)


def _task(
    kind: PlaceKind,
    tenant: TenantRow,
    who: AccountRow | None,
    place: str,
    *,
    connection_id: uuid.UUID | None = None,
) -> ConsentKey:
    platform = "discord" if kind in ("conversation", "channel") else ""
    return ConsentKey(
        tenant.id,
        who.id if who else None,
        "agent_1",
        platform,
        place,
        kind,
        connection_id,
    )


def test_the_kinds_the_store_names_are_the_kinds_the_table_allows() -> None:
    assert set(get_args(PlaceKind)) == set(CONSENT_PLACES)


@pytest.mark.parametrize(
    ("kind", "lasts"),
    [("conversation", False), ("routine", True), ("watch", True), ("workflow", True),
     ("channel", True)],
)  # fmt: skip
async def test_each_kind_of_yes_lasts_a_day_or_stands(
    db_session: AsyncSession, kind: PlaceKind, lasts: bool
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    key = _task(kind, tenant, ana, "p1")
    await allow(db_session, key)
    now = datetime.now(UTC)
    assert await is_allowed(db_session, key, now=now)
    later = now + timedelta(days=30)
    assert await is_allowed(db_session, key, now=later) is lasts
    for other in (
        replace(key, place_id="p2"),
        replace(key, agent_id="agent_2"),
        replace(key, account_id=(await make_account(db_session, tenant=tenant)).id),
    ):
        assert not await is_allowed(db_session, other, now=now), f"{other} was never allowed"
    for another in set(get_args(PlaceKind)) - {kind}:
        other_kind = replace(
            key,
            kind=another,
            platform="" if another not in ("conversation", "channel") else "discord",
        )
        assert not await is_allowed(db_session, other_kind, now=now), (
            f"a {kind} yes is not a {another} yes"
        )


async def test_a_yes_for_one_connection_is_not_a_yes_for_all_or_another(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    docs, wiki = (
        await _connection(db_session, tenant),
        await _connection(db_session, tenant, "wiki"),
    )
    everything = _task("routine", tenant, ana, "r1")
    for_docs = replace(everything, connection_id=docs.id)
    for_wiki = replace(everything, connection_id=wiki.id)
    now = datetime.now(UTC)

    await allow(db_session, for_docs)
    assert await is_allowed(db_session, for_docs, now=now)
    assert not await is_allowed(db_session, for_wiki, now=now), "another connection"
    assert not await is_allowed(db_session, everything, now=now), "a yes for one is not for all"

    await allow(db_session, everything)
    assert await is_allowed(db_session, everything, now=now)
    assert await is_allowed(db_session, for_wiki, now=now), "a yes for all covers each connection"
    await allow(db_session, everything)
    await allow(db_session, for_docs)
    assert await _held(db_session) == 2, "asking again keeps one of each, none twice"


async def test_only_a_channel_yes_may_have_no_person_and_the_table_holds_it(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    docs = await _connection(db_session, tenant)
    for kind in ("conversation", "routine", "watch", "workflow"):
        with pytest.raises(ValueError, match="only a channel"):
            _task(kind, tenant, None, "p1", connection_id=docs.id)
    with pytest.raises(ValueError, match="names its connection"):
        await allow(db_session, _task("channel", tenant, None, "c1"))
    with pytest.raises(ValueError, match="names its agent"):
        ConsentKey(tenant.id, ana.id, "agent_1", "discord", "r1", "routine")

    now = datetime.now(UTC)
    channel = _task("channel", tenant, None, "c1", connection_id=docs.id)
    await allow(db_session, channel)
    assert await is_allowed(db_session, channel, now=now)
    assert not await is_allowed(db_session, replace(channel, account_id=ana.id), now=now), (
        "a yes for people from outside is not a team member's"
    )
    assert not await is_allowed(
        db_session, replace(channel, connection_id=None, account_id=ana.id), now=now
    )
    await allow(db_session, replace(channel, account_id=ana.id))
    assert not await is_allowed(
        db_session, replace(channel, account_id=None, place_id="c2"), now=now
    )

    row = {"tenant_id": tenant.id, "agent_id": "agent_1", "place_id": "x", "allowed_at": NOW}
    for bad in (
        {"kind": "routine", "platform": ""},  # no person
        {"kind": "channel", "platform": "discord"},  # no person, no connection
        {"kind": "routine", "platform": "discord", "account_id": ana.id},  # platform of a task
        {"kind": "conversation", "platform": "", "account_id": ana.id},  # no platform
        {"kind": "other", "platform": "", "account_id": ana.id},  # not a kind
    ):
        with pytest.raises(IntegrityError):
            async with db_session.begin_nested():
                db_session.add(ConnectionConsent(**row, **bad))
                await db_session.flush()


async def test_a_yes_ends_with_the_person_the_connection_and_the_agent(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    docs, wiki = (
        await _connection(db_session, tenant),
        await _connection(db_session, tenant, "wiki"),
    )
    now = datetime.now(UTC)
    keys = {
        "ana": _task("routine", tenant, ana, "r1", connection_id=docs.id),
        "ben": _task("routine", tenant, ben, "r1", connection_id=docs.id),
        "wiki": _task("routine", tenant, ana, "r1", connection_id=wiki.id),
        "channel": _task("channel", tenant, None, "c1", connection_id=docs.id),
    }
    for key in keys.values():
        await allow(db_session, key)

    await db_session.execute(delete(Account).where(Account.id == ana.id))
    await db_session.flush()
    db_session.expire_all()
    assert [await is_allowed(db_session, k, now=now) for k in keys.values()] == [
        False, True, False, True,
    ], "the person's own go with them, the others stay"  # fmt: skip

    await db_session.execute(text("DELETE FROM connections WHERE id = :id"), {"id": docs.id})
    assert [await is_allowed(db_session, k, now=now) for k in keys.values()] == [False] * 4

    for key in (keys["ben"], replace(keys["ben"], agent_id="agent_2")):
        await allow(db_session, replace(key, connection_id=None))
    await connection_consents.end_for_agent(db_session, tenant_id=tenant.id, agent_id="agent_1")
    assert not await is_allowed(db_session, replace(keys["ben"], connection_id=None), now=now)
    assert await is_allowed(
        db_session, replace(keys["ben"], connection_id=None, agent_id="agent_2"), now=now
    ), "another agent keeps its own"


@pytest.mark.parametrize("kind", ["routine", "watch", "workflow", "channel", "conversation"])
async def test_blocking_an_agent_ends_a_yes_of_every_kind(
    db_session: AsyncSession, kind: PlaceKind
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    docs = await _connection(db_session, tenant)
    key = _task(kind, tenant, ana, "p1", connection_id=docs.id)
    await allow(db_session, key)
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("agent", agent_id="agent_1"),
        key="agent_connections",
        value="off",
        set_by=None,
        surface="cli",
    )
    assert await _held(db_session) == 0


async def test_a_yes_ends_with_the_share_that_let_the_person_give_it(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    adder, ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(3)]
    docs = await connection_store.create_connection(
        db_session, tenant_id=tenant.id, key="docs", name="docs", url="https://docs.example.com/mcp",
        sign_in="none", signed_server=None, added_by=adder.id,
    )  # fmt: skip
    wiki = await _connection(db_session, tenant, "wiki")
    now = datetime.now(UTC)

    async def share(
        audience: str, person: AccountRow | None = None, conn: ConnectionRow = docs
    ) -> uuid.UUID:
        row = await connection_store.add_share(
            db_session, tenant_id=tenant.id, connection_id=conn.id, audience=audience,  # type: ignore[arg-type]
            person_id=person.id if person else None, state="approved", requested_by=None,
        )  # fmt: skip
        return row.id

    async def say_yes() -> dict[str, ConsentKey]:
        keys = {
            who.id.hex: _task("routine", tenant, who, "r1", connection_id=docs.id)
            for who in (adder, ana, ben)
        }
        keys["wiki"] = _task("routine", tenant, ana, "r1", connection_id=wiki.id)
        for key in keys.values():
            await allow(db_session, key)
        return keys

    async def standing(keys: dict[str, ConsentKey]) -> list[str]:
        return [n for n, k in keys.items() if await is_allowed(db_session, k, now=now)]

    keys = await say_yes()
    for_ana = await share("person", ana)
    await share("person", ben)
    await connection_store.drop_share(db_session, tenant_id=tenant.id, share_id=for_ana)
    assert await standing(keys) == [adder.id.hex, ben.id.hex, "wiki"], (
        "one person's share ended: their yes for it, no one else's, none for another connection"
    )

    everyone = await share("everyone")
    await connection_store.drop_share(db_session, tenant_id=tenant.id, share_id=everyone)
    assert await standing(keys) == [adder.id.hex, "wiki"], (
        "everyone's share ended: whoever added the connection still reaches it"
    )

    await allow(db_session, keys[ana.id.hex])
    pending = await connection_store.add_share(
        db_session, tenant_id=tenant.id, connection_id=docs.id, audience="everyone",
        state="pending", requested_by=None,
    )  # fmt: skip
    await connection_store.drop_share(db_session, tenant_id=tenant.id, share_id=pending.id)
    assert ana.id.hex in await standing(keys), "a share nobody approved let no one say yes"


async def test_the_outside_switch_and_its_channel_yes_end_with_the_share_to_everyone(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    docs = await _connection(db_session, tenant)
    assert not docs.outside, "off until an admin turns it on"
    channel = _task("channel", tenant, None, "c1", connection_id=docs.id)
    now = datetime.now(UTC)
    everyone = await connection_store.add_share(
        db_session, tenant_id=tenant.id, connection_id=docs.id, audience="everyone",
        state="approved", requested_by=None,
    )  # fmt: skip

    async def outside() -> bool:
        found = await connection_store.get_connection(
            db_session, tenant_id=tenant.id, connection_id=docs.id
        )
        assert found is not None
        return found.outside

    for turn_off in ("switch", "share"):
        await connection_store.set_outside(
            db_session, tenant_id=tenant.id, connection_id=docs.id, outside=True
        )
        await allow(db_session, channel)
        assert await outside() and await is_allowed(db_session, channel, now=now)
        if turn_off == "switch":
            await connection_store.set_outside(
                db_session, tenant_id=tenant.id, connection_id=docs.id, outside=False
            )
        else:
            await connection_store.drop_share(db_session, tenant_id=tenant.id, share_id=everyone.id)
        assert not await outside(), f"off with the {turn_off}"
        assert not await is_allowed(db_session, channel, now=now), (
            f"its yes goes with the {turn_off}"
        )


async def test_a_yes_for_a_task_ends_when_the_task_is_deleted(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    routine = await make_routine(db_session, tenant=tenant)
    flow = await workflows.create_workflow(
        db_session, tenant_id=tenant.id, owner_account_id=ana.id, name="flow", spec={}
    )
    watch_id = uuid.uuid4()
    keys = {
        "routine": _task("routine", tenant, ana, str(routine.id)),
        "workflow": _task("workflow", tenant, ana, str(flow.id)),
        "watch": _task("watch", tenant, ana, str(watch_id)),
    }
    kept = _task("routine", tenant, ana, str(uuid.uuid4()))
    for key in (*keys.values(), kept):
        await allow(db_session, key)

    await routines.delete_routine(db_session, routine.id, tenant_id=tenant.id)
    await workflows.delete_workflow(db_session, tenant_id=tenant.id, workflow_id=flow.id)
    await watches.delete_watch(db_session, watch_id, now=now)
    assert [await is_allowed(db_session, k, now=now) for k in keys.values()] == [False] * 3
    assert await is_allowed(db_session, kept, now=now), "another task keeps its own"


async def test_a_routine_edit_ends_its_yes_unless_its_owner_made_it_on_the_web(
    db_session: AsyncSession,
) -> None:
    """The yes was for this task, this room and this agent; the owner's own web edit goes on
    with it (a new agent too), every other change asks again."""
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    docs = await _connection(db_session, tenant)
    now = datetime.now(UTC)
    routine = await routines.create_routine(
        db_session, tenant_id=tenant.id, created_by_user_id="u-ana", agent_id="agent_1",
        agent_name="Helper", cron_expr="0 9 * * *", timezone_="UTC", trigger_message="report",
        destination_kind="channel", destination_id="c1", channel_id="c1",
    )  # fmt: skip
    key = _task("routine", tenant, ana, str(routine.id), connection_id=None)

    async def edit(**change: Any) -> None:
        owner = change.pop("by", "u-ana")
        web = change.pop("web", False)
        await routines.update_routine(
            db_session, routine.id, tenant_id=tenant.id, edited_by=owner, by_owner_on_web=web,
            **change,
        )  # fmt: skip

    async def stands(agent: str = "agent_1") -> bool:
        return await is_allowed(db_session, replace(key, agent_id=agent), now=now)

    await allow(db_session, key)
    await edit(cron_expr="0 10 * * *", enabled=False)
    assert await stands(), "when it runs or whether it is on is not what was allowed"

    for change in (
        {"trigger_message": "another task"},
        {"destination_kind": "channel", "destination_id": "c2", "channel_id": "c2"},
        {"agent_id": "agent_2", "agent_name": "Other"},
        {"trigger_message": "by an admin", "by": "u-admin", "web": True},
        {"trigger_message": "from chat"},
    ):
        await allow(db_session, key)
        await connection_run_asks.open_ask(
            db_session, tenant_id=tenant.id, account_id=ana.id, agent_id="agent_1",
            kind="routine", place_id=str(routine.id), connection_id=docs.id,
        )  # fmt: skip
        await edit(**change)
        assert not await stands() and not await stands("agent_2"), change
        assert not await connection_run_asks.list_for_task(
            db_session, kind="routine", place_id=str(routine.id)
        )

    await allow(db_session, key)
    current = await routines.get_routine(db_session, routine.id, tenant_id=tenant.id)
    assert current is not None
    await routines.operator_reword_routine(
        db_session, routine.id, tenant_id=tenant.id, trigger_message="reworded",
        expected_sha256=routines.prompt_sha256(current.trigger_message),
        expected_updated_at=current.updated_at, operator="ops", reason="old tool",
    )  # fmt: skip
    assert not await stands(), "an operator's reword is a change of task too"

    await allow(db_session, key)
    await edit(trigger_message="the owner's web edit", web=True)
    await edit(destination_kind="channel", destination_id="c3", channel_id="c3", web=True)
    assert await stands(), "their own edit on the web goes on with it"
    await edit(agent_id="agent_3", agent_name="Third", web=True)
    assert await stands("agent_3") and not await stands(), "to the agent they gave it"


async def test_taking_back_a_task_s_yes_ends_the_person_s_own_and_no_other(
    db_session: AsyncSession,
) -> None:
    """A workflow keeps a yes for each person who published or accepted it: one person's Stop
    is not another's."""
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    docs = await _connection(db_session, tenant)
    now = datetime.now(UTC)
    keys = [_task("workflow", tenant, who, "w-1", connection_id=docs.id) for who in (ana, ben)]
    for key in keys:
        await allow(db_session, key)

    await standing.stop(
        db_session, tenant_id=tenant.id, account_id=ana.id, agent_id="agent_1", kind="workflow",
        place_id="w-1", connection_id=docs.id,
    )  # fmt: skip

    assert [await is_allowed(db_session, key, now=now) for key in keys] == [False, True]


async def test_the_person_less_yes_is_not_the_persons_to_see_or_erase(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="730000000000000022", tenant=tenant, account=ana
    )
    docs = await _connection(db_session, tenant)
    channel = _task("channel", tenant, None, "c1", connection_id=docs.id)
    await allow(db_session, channel)
    await allow(db_session, _task("routine", tenant, ana, "r1"))
    await db_session.flush()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (
        await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    ).db
    assert (preview.connection_consents.count, report.connection_consents) == (1, 1)
    assert await is_allowed(db_session, channel, now=datetime.now(UTC)), "it holds nothing of them"
