"""Store for the per-tenant access policy: open when absent, closed when unreadable."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable

import pytest
from daimon.core._models import DiscordAudienceState
from daimon.core.access_policy import OPEN_ACCESS_POLICY, TenantAccessPolicy
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyMovedOn,
    clear_access_policy,
    load_access_policy,
    load_access_policy_and_revision,
    policy_revision,
    set_access_policy,
)
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


async def test_tenant_without_a_policy_row_gets_the_open_default(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)

    assert await load_access_policy(db_session, tenant_id=tenant.id) == OPEN_ACCESS_POLICY


async def test_set_then_load_round_trips_and_overwrites(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    first = TenantAccessPolicy(invoker_user_ids=("u1",), sealed_channel_ids=("vault",))
    second = TenantAccessPolicy(protected_channel_ids=("client",))

    await set_access_policy(db_session, tenant_id=tenant.id, policy=first)
    assert await load_access_policy(db_session, tenant_id=tenant.id) == first

    await set_access_policy(db_session, tenant_id=tenant.id, policy=second)
    db_session.expire_all()
    assert await load_access_policy(db_session, tenant_id=tenant.id) == second


@pytest.mark.parametrize(
    "stored",
    ['{"invoker_user_ids": "not-a-list!"}', '{"typo_ids": []}', "null", "[]", '"open"'],
    ids=["bad-field", "unknown-field", "json-null", "array", "string"],
)
async def test_unreadable_row_raises_instead_of_falling_open(
    db_session: AsyncSession, stored: str
) -> None:
    """Only an absent row is open; a present row that isn't a valid policy object
    -- JSON null included -- fails closed."""
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": stored},
    )

    with pytest.raises(AccessPolicyUnreadable):
        await load_access_policy(db_session, tenant_id=tenant.id)


async def test_clear_removes_the_row_and_reports_whether_one_existed(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(invoker_user_ids=("u1",))
    )

    assert await clear_access_policy(db_session, tenant_id=tenant.id) is True
    assert await clear_access_policy(db_session, tenant_id=tenant.id) is False, "nothing left"
    assert await load_access_policy(db_session, tenant_id=tenant.id) == OPEN_ACCESS_POLICY


async def _stored(session: AsyncSession, tenant_id: object) -> dict[str, object]:
    return (
        await session.execute(
            text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t"),
            {"t": tenant_id},
        )
    ).scalar_one()


async def test_spaces_and_excluded_rooms_round_trip_and_are_left_out_while_empty(
    db_session: AsyncSession,
) -> None:
    """A build from before Spaces forbids unknown keys, so a row that sets none stays readable."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="900")
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(sealed_channel_ids=("c1",))
    )
    assert not {"spaces", "excluded_room_ids"} & (await _stored(db_session, tenant.id)).keys()
    compiled = from_yaml_spaces(
        {"team": {"member_roles": ["301"], "meetings": ["m-1"]}}, excluded_rooms=["401"]
    )
    policy = TenantAccessPolicy(**compiled)
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    db_session.expire_all()
    loaded = await load_access_policy(db_session, tenant_id=tenant.id)
    assert (loaded.spaces, loaded.excluded_room_ids) == (compiled["spaces"], ("401",))


async def test_spaces_that_fail_their_checks_are_refused_and_a_stored_one_fails_closed(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="900")
    no_roles = TenantAccessPolicy(spaces={"team": {"meetings": ["m-1"]}})
    with pytest.raises(ValueError, match="role"):
        await set_access_policy(db_session, tenant_id=tenant.id, policy=no_roles)
    with pytest.raises(ValueError, match="numeric"):
        TenantAccessPolicy(excluded_room_ids=("general",))
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": '{"spaces": {"team": {"meetings": ["m-1"]}}}'},
    )
    with pytest.raises(AccessPolicyUnreadable):
        await load_access_policy(db_session, tenant_id=tenant.id)


async def test_each_write_is_a_numbered_revision_and_an_edit_on_an_old_one_is_refused(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    shown, base = await load_access_policy_and_revision(db_session, tenant_id=tenant.id)
    assert (shown, base.rev) == (OPEN_ACCESS_POLICY, 0)
    first = TenantAccessPolicy(invoker_user_ids=("u1",))
    assert (
        await set_access_policy(
            db_session, tenant_id=tenant.id, policy=first, base=base, why="pilot", approved_by="Ana"
        )
        == 1
    )
    shown, base = await load_access_policy_and_revision(db_session, tenant_id=tenant.id)
    assert (shown, base.rev) == (first, 1)
    assert await set_access_policy(db_session, tenant_id=tenant.id, policy=OPEN_ACCESS_POLICY) == 2
    with pytest.raises(PolicyMovedOn) as moved:
        await set_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(invoker_user_ids=("u2",)),
            base=base,
        )
    assert (moved.value.base, moved.value.now) == (1, 2)
    _, base = await load_access_policy_and_revision(db_session, tenant_id=tenant.id)
    assert await clear_access_policy(db_session, tenant_id=tenant.id, base=base) is True
    assert await clear_access_policy(db_session, tenant_id=tenant.id) is False
    rows = (
        await db_session.execute(
            text(
                "SELECT rev, parent, why, approved_by FROM access_policy_revisions"
                " WHERE tenant_id = :t ORDER BY rev"
            ),
            {"t": tenant.id},
        )
    ).all()
    assert [tuple(r) for r in rows] == [
        (1, None, "pilot", "Ana"),
        (2, 1, None, None),
        (3, 2, None, None),
    ], "a refused edit and a clear of nothing number nothing"


async def _committed_state(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> object:
    """The stored row, the server's facts state and the revisions, as committed."""
    async with sessions() as s:
        row = (
            await s.execute(
                text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t"),
                {"t": tenant_id},
            )
        ).scalar_one_or_none()
        facts = (
            await s.execute(
                select(DiscordAudienceState.complete, DiscordAudienceState.generation).where(
                    DiscordAudienceState.tenant_id == tenant_id
                )
            )
        ).one()
        return row, tuple(facts), await policy_revision(s, tenant_id=tenant_id)


@pytest.mark.parametrize("change", ["update", "clear"])
async def test_an_edit_on_a_row_changed_without_a_revision_is_refused_before_any_write(
    db_committing_engine: AsyncEngine, change: str
) -> None:
    """A release that numbers no revisions still moves the policy on, and a refused edit
    leaves the policy, the room facts and the revisions as they were even when its caller
    commits."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as s:
        tenant_id = (await make_tenant(s)).id
        s.add(DiscordAudienceState(tenant_id=tenant_id, complete=True, generation=4))
        await set_access_policy(
            s, tenant_id=tenant_id, policy=TenantAccessPolicy(invoker_user_ids=("u1",))
        )
    async with sessions() as s:
        _, base = await load_access_policy_and_revision(s, tenant_id=tenant_id)
    async with sessions.begin() as s:
        # Written the way the release before revisions writes: no revision row.
        if change == "update":
            await s.execute(
                text(
                    "UPDATE tenant_access_policies SET policy = CAST(:p AS jsonb)"
                    " WHERE tenant_id = :t"
                ),
                {"t": tenant_id, "p": '{"invoker_user_ids": ["u9"]}'},
            )
        else:
            await s.execute(
                text("DELETE FROM tenant_access_policies WHERE tenant_id = :t"), {"t": tenant_id}
            )
    before = await _committed_state(sessions, tenant_id)
    edits: list[Callable[[AsyncSession], Awaitable[object]]] = [
        lambda s: set_access_policy(
            s,
            tenant_id=tenant_id,
            # A team room change would make the room facts unknown.
            policy=TenantAccessPolicy(team_room_ids=("1001",)),
            base=base,
        ),
        lambda s: clear_access_policy(s, tenant_id=tenant_id, base=base),
    ]
    for edit in edits:
        async with sessions() as s:
            with pytest.raises(PolicyMovedOn):
                await edit(s)
            await s.commit()
        assert await _committed_state(sessions, tenant_id) == before
    async with sessions.begin() as s:
        await s.execute(text("DELETE FROM tenants WHERE id = :t"), {"t": tenant_id})


async def test_erasing_an_account_clears_the_notes_it_typed_and_keeps_others(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    policy = TenantAccessPolicy(invoker_user_ids=("u1",))
    for who, why in ((ana, "for Ana's pilot"), (ben, "Ana asked")):
        await set_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=policy,
            written_by=who.id,
            why=why,
            approved_by="Cy",
        )
    await db_session.flush()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (await purge_account(sm=db_session_factory, account_id=ana.id)).db
    assert (preview.access_policy_notes.count, report.access_policy_notes) == (1, 1)
    rows = (
        await db_session.execute(
            text(
                "SELECT rev, written_by_account_id, why, approved_by FROM access_policy_revisions"
                " WHERE tenant_id = :t ORDER BY rev"
            ),
            {"t": tenant.id},
        )
    ).all()
    assert [tuple(r) for r in rows] == [
        (1, None, None, None),
        (2, ben.id, "Ana asked", "Cy"),
    ], "another admin's note stays until the workspace is retired"


async def test_an_empty_pin_map_is_left_out_of_the_stored_row(db_session: AsyncSession) -> None:
    """A process built before pins existed must still read the row."""
    tenant = await make_tenant(db_session)
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(sealed_channel_ids=("c1",))
    )
    stored = (
        await db_session.execute(
            text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t"),
            {"t": tenant.id},
        )
    ).scalar_one()
    assert "agent_channel_pins" not in stored
    assert await load_access_policy(db_session, tenant_id=tenant.id) == TenantAccessPolicy(
        sealed_channel_ids=("c1",)
    )


async def test_a_row_with_the_old_member_guest_list_still_loads(db_session: AsyncSession) -> None:
    """Earlier builds stored a Teams guest list; guests are members now, so it is dropped."""
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": '{"sealed_channel_ids": ["c1"], "member_guest_ids": ["g1"]}'},
    )

    assert await load_access_policy(db_session, tenant_id=tenant.id) == TenantAccessPolicy(
        sealed_channel_ids=("c1",)
    ), "the guest list is ignored, the rest kept"


@pytest.mark.parametrize("field", ["invoker_role_ids", "internal_role_ids"])
async def test_discord_role_policy_roundtrip_and_everyone_rejection(
    db_session: AsyncSession,
    field: str,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="111")
    policy = TenantAccessPolicy.model_validate({field: ["222"]})
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    db_session.expire_all()
    assert await load_access_policy(db_session, tenant_id=tenant.id) == policy
    with pytest.raises(ValueError, match="@everyone"):
        await set_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy.model_validate({field: ["111"]}),
        )


@pytest.mark.parametrize("platform", ["slack", "teams"])
@pytest.mark.parametrize("field", ["invoker_role_ids", "internal_role_ids"])
async def test_other_platforms_reject_role_writes_and_invalid_rows(
    db_session: AsyncSession, platform: str, field: str
) -> None:
    tenant = await make_tenant(db_session, platform=platform)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Discord"):
        await set_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy.model_validate({field: ["222"]}),
        )
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": '{"' + field + '": ["222"]}'},
    )
    with pytest.raises(AccessPolicyUnreadable):
        await load_access_policy(db_session, tenant_id=tenant.id)


async def test_admin_bypass_old_row_and_durable_switch(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": '{"invoker_user_ids": ["u1"]}'},
    )
    policy = await load_access_policy(db_session, tenant_id=tenant.id)
    assert policy.invoker_admin_bypass
    updated = policy.model_copy(update={"invoker_admin_bypass": False})
    await set_access_policy(db_session, tenant_id=tenant.id, policy=updated)
    db_session.expire_all()
    assert await load_access_policy(db_session, tenant_id=tenant.id) == updated


async def test_agent_invoker_roles_roundtrip(db_session: AsyncSession) -> None:
    from daimon.core.access_policy import AgentRule

    tenant = await make_tenant(db_session, platform="discord", workspace_id="111")
    policy = TenantAccessPolicy(agent_rules={"restricted": AgentRule(invoker_role_ids=("123",))})
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    assert await load_access_policy(db_session, tenant_id=tenant.id) == policy


@pytest.mark.parametrize("platform", ["slack", "teams", "cli", "discord"])
async def test_agent_invoker_roles_writer_rejects_platform_and_everyone(
    db_session: AsyncSession,
    platform: str,
) -> None:
    from typing import cast

    from daimon.core.access_policy import AgentRule
    from daimon.core.stores.domain import Platform

    tenant = await make_tenant(db_session, platform=cast(Platform, platform), workspace_id="111")
    policy = TenantAccessPolicy(agent_rules={"restricted": AgentRule(invoker_role_ids=("111",))})
    with pytest.raises(ValueError, match="Discord"):
        await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)


async def test_team_roles_roundtrip_are_pruned_when_empty_and_discord_only(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="111")
    policy = TenantAccessPolicy(internal_role_ids=("222", "333"), team_role_ids=("222",))
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    db_session.expire_all()
    assert await load_access_policy(db_session, tenant_id=tenant.id) == policy

    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=policy.model_copy(update={"team_role_ids": ()}),
    )
    stored = (
        await db_session.execute(
            text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t"),
            {"t": tenant.id},
        )
    ).scalar_one()
    assert "team_role_ids" not in stored, "an empty list is left out, for older readers"

    with pytest.raises(ValueError, match="@everyone"):
        await set_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(internal_role_ids=("222", "111"), team_role_ids=("111",)),
        )
    slack = await make_tenant(db_session, platform="slack")
    with pytest.raises(ValueError, match="Discord"):
        await set_access_policy(
            db_session,
            tenant_id=slack.id,
            policy=policy,
        )
