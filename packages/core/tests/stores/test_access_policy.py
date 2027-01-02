"""Store for the per-tenant access policy: open when absent, closed when unreadable."""

from __future__ import annotations

import ast
import asyncio
import json
import re
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path

import pytest
from daimon.core._models import DiscordAudienceState
from daimon.core.access_policy import (
    OPEN_ACCESS_POLICY,
    AgentRule,
    ChannelRule,
    TenantAccessPolicy,
)
from daimon.core.approval_gate import set_approval_gate
from daimon.core.authz import Subject
from daimon.core.channel_changes import ChannelActor
from daimon.core.channel_rules import set_category_rule
from daimon.core.channel_settings import clear_thread_override
from daimon.core.permissions import with_agent_rule, with_channel_rule, without_agent_rules
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBase,
    PolicyBusyError,
    PolicyMovedOn,
    clear_access_policy,
    internal_role_ids,
    load_access_policy,
    load_access_policy_and_revision,
    lock_access_policy,
    policy_base,
    policy_revision,
    set_access_policy,
)
from daimon.core.stores.agent_rename import rename_policy_keys
from daimon.core.team_rooms import TeamRoomTarget, set_team_room
from daimon.core.workspace_settings import set_invokers
from daimon.testing.access_policy import seed_access_policy, unseed_access_policy
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..conftest import wait_for_pg_blocker


async def test_tenant_without_a_policy_row_gets_the_open_default(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)

    assert await load_access_policy(db_session, tenant_id=tenant.id) == OPEN_ACCESS_POLICY


async def test_set_then_load_round_trips_and_overwrites(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    first = TenantAccessPolicy(invoker_user_ids=("u1",), sealed_channel_ids=("vault",))
    second = TenantAccessPolicy(protected_channel_ids=("client",))

    await seed_access_policy(db_session, tenant_id=tenant.id, policy=first)
    assert await load_access_policy(db_session, tenant_id=tenant.id) == first

    await seed_access_policy(db_session, tenant_id=tenant.id, policy=second)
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

    for read in (load_access_policy, internal_role_ids):
        with pytest.raises(AccessPolicyUnreadable):
            await read(db_session, tenant_id=tenant.id)


async def test_clear_removes_the_row_and_reports_whether_one_existed(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await seed_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(invoker_user_ids=("u1",))
    )

    assert await unseed_access_policy(db_session, tenant_id=tenant.id) is True
    assert await unseed_access_policy(db_session, tenant_id=tenant.id) is False, "nothing left"
    assert await load_access_policy(db_session, tenant_id=tenant.id) == OPEN_ACCESS_POLICY


async def _stored(session: AsyncSession, tenant_id: object) -> dict[str, object]:
    return (
        await session.execute(
            text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t"),
            {"t": tenant_id},
        )
    ).scalar_one()


@pytest.mark.parametrize(
    "attachments",
    [
        [],
        {"records": {}},
        {
            "records": {
                "v": [
                    None,
                    False,
                    True,
                    0,
                    -1,
                    100000000000000000000,
                    "1e20",
                    "é",
                    "😀",
                    "\u0001",
                    "\\u0000",
                    {},
                    [],
                ]
            }
        },
    ],
    ids=["list", "empty-block", "mapping"],
)
async def test_spaces_and_excluded_rooms_round_trip_and_are_left_out_while_empty(
    db_session: AsyncSession, attachments: object
) -> None:
    """A build from before Spaces forbids unknown keys, so a row that sets none stays readable."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="900")
    await seed_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(sealed_channel_ids=("c1",))
    )
    assert not {"spaces", "excluded_room_ids"} & (await _stored(db_session, tenant.id)).keys()
    compiled = from_yaml_spaces(
        {"team": {"member_roles": ["301"], "agent": "a-1", "mcp_servers": attachments}},
        excluded_rooms=["401"],
    )
    policy = TenantAccessPolicy(
        **{
            **compiled,
            "spaces": {"team": {**compiled["spaces"]["team"], "mcp_servers": attachments}},
        }
    )
    expected = ["records"] if attachments == {"records": {}} else attachments
    await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    db_session.expire_all()
    stored = await _stored(db_session, tenant.id)
    assert json.dumps(stored["spaces"]["team"]["mcp_servers"], sort_keys=True) == json.dumps(
        expected, sort_keys=True
    )
    loaded = await load_access_policy(db_session, tenant_id=tenant.id)
    assert (loaded.spaces, loaded.excluded_room_ids) == (compiled["spaces"], ("401",))
    assert json.dumps(loaded.spaces["team"]["mcp_servers"], sort_keys=True) == json.dumps(
        expected, sort_keys=True
    )


@pytest.mark.parametrize(
    ("attachments", "problem", "insert_unreadable"),
    [
        pytest.param(
            None, " names no member_roles or guest_roles: nobody could use it", True, id="no-roles"
        ),
        pytest.param(
            {"archive": {}, "records": []},
            " mcp_servers['records'] must be a JSON object of finite values",
            True,
            id="malformed-block",
        ),
        pytest.param(
            {"records": {"v": 1.5}},
            " mcp_servers['records'] must use integers for numbers",
            True,
            id="stored-float",
        ),
        pytest.param(
            {"records": {"v": [1.0]}},
            " mcp_servers['records'] must use integers for numbers",
            False,
            id="one-float",
        ),
        pytest.param(
            {"records": {"v": [0.25]}},
            " mcp_servers['records'] must use integers for numbers",
            False,
            id="fraction",
        ),
        pytest.param(
            {"records": {"v": [0.0]}},
            " mcp_servers['records'] must use integers for numbers",
            False,
            id="zero-float",
        ),
        pytest.param(
            {"records": {"v": [-0.0]}},
            " mcp_servers['records'] must use integers for numbers",
            False,
            id="negative-zero",
        ),
        pytest.param(
            {"records": {"v": [1e20]}},
            " mcp_servers['records'] must use integers for numbers",
            False,
            id="large-exponent",
        ),
        pytest.param(
            {"records": {"v": [1e-20]}},
            " mcp_servers['records'] must use integers for numbers",
            False,
            id="small-exponent",
        ),
        pytest.param(
            {"records": {"v": ["a\u0000b"]}},
            " mcp_servers['records'] must not contain U+0000",
            False,
            id="nul-value",
        ),
        pytest.param(
            {"records": {"v": [{"a\u0000b": "value"}]}},
            " mcp_servers['records'] must not contain U+0000",
            False,
            id="nul-key",
        ),
        pytest.param(
            {"records": {"v": ["\ud800"]}},
            " mcp_servers['records'] must be a JSON object of finite values",
            False,
            id="unpaired-surrogate",
        ),
        pytest.param(
            {"records": {"v": [{1: "bad"}]}},
            " mcp_servers['records'] must be a JSON object of finite values",
            False,
            id="non-text-key",
        ),
        pytest.param(
            {"records": {"v": [date(2026, 12, 19)]}},
            " mcp_servers['records'] must be a JSON object of finite values",
            False,
            id="date",
        ),
        pytest.param(
            {"records": {"v": [float("inf")]}},
            " mcp_servers['records'] must be a JSON object of finite values",
            False,
            id="infinite",
        ),
        pytest.param(
            {"records": {"v": [10 ** min(sys.get_int_max_str_digits() or 131072, 131072)]}},
            " mcp_servers['records'] contains an integer too large to store",
            False,
            id="over-integer-limit",
        ),
    ],
)
async def test_spaces_that_fail_their_checks_are_refused_and_a_stored_one_fails_closed(
    db_session: AsyncSession, attachments: object, problem: str, insert_unreadable: bool
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="900")
    space = (
        {"agent": "a-1"}
        if attachments is None
        else {
            "member_roles": ["301"],
            "mcp_servers": attachments,
        }
    )
    policy = TenantAccessPolicy(spaces={"north": space})
    assert await seed_access_policy(db_session, tenant_id=tenant.id, policy=OPEN_ACCESS_POLICY) == 1
    before = await _stored(db_session, tenant.id)
    with pytest.raises(ValueError) as err:
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    assert str(err.value) == "space 'north'" + problem
    assert await _stored(db_session, tenant.id) == before
    assert await policy_revision(db_session, tenant_id=tenant.id) == 1

    if insert_unreadable:
        unreadable = await make_tenant(db_session, platform="discord", workspace_id="901")
        await db_session.execute(
            text(
                "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
            ),
            {"t": unreadable.id, "p": json.dumps({"spaces": {"north": space}})},
        )
        for read in (load_access_policy, internal_role_ids):
            with pytest.raises(AccessPolicyUnreadable):
                await read(db_session, tenant_id=unreadable.id)
    with pytest.raises(ValueError, match="numeric"):
        TenantAccessPolicy(excluded_room_ids=("general",))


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
    assert await seed_access_policy(db_session, tenant_id=tenant.id, policy=OPEN_ACCESS_POLICY) == 2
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
    assert await unseed_access_policy(db_session, tenant_id=tenant.id) is False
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
) -> tuple[str, tuple[bool, int], int]:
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
        return (
            json.dumps(row, sort_keys=True),
            (facts[0], facts[1]),
            await policy_revision(s, tenant_id=tenant_id),
        )


@pytest.mark.parametrize("change", ["update", "clear", "nested-setting"])
async def test_an_edit_on_a_row_changed_without_a_revision_is_refused_before_any_write(
    db_committing_engine: AsyncEngine, change: str
) -> None:
    """A release that numbers no revisions still moves the policy on, and a refused edit
    leaves the policy, the room facts and the revisions as they were even when its caller
    commits."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    initial = TenantAccessPolicy(invoker_user_ids=("u1",))
    if change == "nested-setting":
        initial = TenantAccessPolicy(
            spaces={
                "north": {
                    "member_roles": ["301"],
                    "mcp_servers": {"records": {"drive": {"folders": [{"shared": False}]}}},
                }
            }
        )
    async with sessions.begin() as s:
        tenant_id = (await make_tenant(s)).id
        s.add(DiscordAudienceState(tenant_id=tenant_id, complete=True, generation=4))
        await seed_access_policy(s, tenant_id=tenant_id, policy=initial)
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
        elif change == "nested-setting":
            await s.execute(
                text(
                    "UPDATE tenant_access_policies SET policy = jsonb_set("
                    "policy, '{spaces,north,mcp_servers,records,drive,folders,0,shared}', '0')"
                    " WHERE tenant_id = :t"
                ),
                {"t": tenant_id},
            )
        else:
            await s.execute(
                text("DELETE FROM tenant_access_policies WHERE tenant_id = :t"), {"t": tenant_id}
            )
    before = await _committed_state(sessions, tenant_id)
    assert before[2] == base.rev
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
        await seed_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=policy,
            written_by=who.id,
            why=why,
            approved_by="Cy",
        )
    await db_session.flush()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (
        await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=ana.id)
    ).db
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
    await seed_access_policy(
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
    await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    db_session.expire_all()
    assert await load_access_policy(db_session, tenant_id=tenant.id) == policy
    with pytest.raises(ValueError, match="@everyone"):
        await seed_access_policy(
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
        await seed_access_policy(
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
    for read in (load_access_policy, internal_role_ids):
        with pytest.raises(AccessPolicyUnreadable):
            await read(db_session, tenant_id=tenant.id)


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
    await seed_access_policy(db_session, tenant_id=tenant.id, policy=updated)
    db_session.expire_all()
    assert await load_access_policy(db_session, tenant_id=tenant.id) == updated


async def test_agent_invoker_roles_roundtrip(db_session: AsyncSession) -> None:
    from daimon.core.access_policy import AgentRule

    tenant = await make_tenant(db_session, platform="discord", workspace_id="111")
    policy = TenantAccessPolicy(agent_rules={"restricted": AgentRule(invoker_role_ids=("123",))})
    await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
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
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)


async def test_team_roles_roundtrip_are_pruned_when_empty_and_discord_only(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="111")
    policy = TenantAccessPolicy(internal_role_ids=("222", "333"), team_role_ids=("222",))
    await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    db_session.expire_all()
    assert await load_access_policy(db_session, tenant_id=tenant.id) == policy

    await seed_access_policy(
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
        await seed_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(internal_role_ids=("222", "111"), team_role_ids=("111",)),
        )
    slack = await make_tenant(db_session, platform="slack")
    with pytest.raises(ValueError, match="Discord"):
        await seed_access_policy(
            db_session,
            tenant_id=slack.id,
            policy=policy,
        )


# ---- A saved policy with the old Spaces settings ---------------------------------------------

#: A policy's Spaces as an earlier release stored them: every Space with all three old keys,
#: empty where unset. Ordinary edits must write them back exactly.
OLD_SPACES = {
    "team": {
        "rooms": [],
        "member_roles": ["710000000000000001"],
        "guest_roles": [],
        "meetings": ["m-team"],
        "drive": {"folders": ["f-team"], "personal_access": True},
        "integrations": ["site_stats"],
        "mcp_servers": ["notes"],
        "repos_read": [],
        "repos_write": ["101"],
        "agent": None,
    },
    "quiet": {
        "rooms": ["720000000000000001"],
        "member_roles": ["710000000000000002"],
        "guest_roles": [],
        "meetings": [],
        "drive": {"folders": [], "personal_access": False},
        "integrations": [],
        "mcp_servers": [],
        "repos_read": [],
        "repos_write": [],
        "agent": None,
    },
}
OLD_POLICY = {"spaces": OLD_SPACES, "excluded_room_ids": [], "space_order": ["team", "quiet"]}
POPULATED_POLICY = {
    **OLD_POLICY,
    "spaces": {
        **OLD_SPACES,
        "team": {
            **OLD_SPACES["team"],
            "mcp_servers": {
                "notes": {},
                "records": {"drive": {"folders": ["f1"], "personal_access": False}, "n": None},
            },
        },
    },
}


async def _old_row(session: AsyncSession, policy: dict[str, object]) -> uuid.UUID:
    tenant = await make_tenant(session, platform="discord", workspace_id="700000000000000001")
    await session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": json.dumps(policy)},
    )
    await session.commit()
    return tenant.id


async def test_a_saved_policy_with_old_spaces_settings_reads_and_saves_back_unchanged(
    db_session: AsyncSession,
) -> None:
    tenant_id = await _old_row(db_session, OLD_POLICY)
    loaded = await load_access_policy(db_session, tenant_id=tenant_id)
    assert loaded.spaces == OLD_SPACES, "read as stored: the old settings are not refused"
    await seed_access_policy(
        db_session, tenant_id=tenant_id, policy=loaded.model_copy(update={"invoker_user_ids": ()})
    )
    db_session.expire_all()
    assert (await _stored(db_session, tenant_id))["spaces"] == OLD_SPACES


def _answers_with(agent: str, **extra: object) -> TenantAccessPolicy:
    """A policy that names `agent` in both places a rename moves."""
    return TenantAccessPolicy.model_validate(
        {
            "agent_rules": {agent: {"runs_in": ["C1"]}},
            "spaces": {"guests": {"member_roles": ["301"], "agent": agent}},
            **extra,
        }
    )


async def _named_agents(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> tuple[list[str], str, list[tuple[int, str | None]]]:
    """The agents of `agent_rules`, the Space's agent and the numbered writes, as committed."""
    async with sessions() as s:
        rules, answerer = (
            await s.execute(
                text(
                    "SELECT ARRAY(SELECT jsonb_object_keys(policy->'agent_rules')),"
                    " policy->'spaces'->'guests'->>'agent'"
                    " FROM tenant_access_policies WHERE tenant_id = :t"
                ),
                {"t": tenant_id},
            )
        ).one()
        revisions = await s.execute(
            text("SELECT rev, why FROM access_policy_revisions WHERE tenant_id = :t ORDER BY rev"),
            {"t": tenant_id},
        )
        return rules, answerer, [(r.rev, r.why) for r in revisions]


async def _named_helper(sessions: async_sessionmaker[AsyncSession]) -> tuple[uuid.UUID, PolicyBase]:
    async with sessions.begin() as s:
        tenant_id = (await make_tenant(s)).id
        s.add(DiscordAudienceState(tenant_id=tenant_id, complete=True, generation=4))
        await seed_access_policy(
            s, tenant_id=tenant_id, policy=_answers_with("helper"), why="start"
        )
    async with sessions() as s:
        return tenant_id, (await load_access_policy_and_revision(s, tenant_id=tenant_id))[1]


async def _backend(session: AsyncSession) -> int:
    return (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()


@asynccontextmanager
async def _edit_past_its_check(
    sessions: async_sessionmaker[AsyncSession],
    edit: AsyncSession,
    tenant_id: uuid.UUID,
    base: PolicyBase,
) -> AsyncIterator[asyncio.Task[int]]:
    """A set stopped between its check and its write by a held room-facts row, which a team
    room change writes; it goes on when this ends. It holds no lock of the policy row yet."""
    async with sessions() as facts:
        await facts.execute(
            select(DiscordAudienceState.tenant_id)
            .where(DiscordAudienceState.tenant_id == tenant_id)
            .with_for_update()
        )
        editor = await _backend(edit)
        editing = asyncio.create_task(
            set_access_policy(
                edit,
                tenant_id=tenant_id,
                policy=_answers_with("helper", team_room_ids=["1001"]),
                base=base,
                why="edit",
            )
        )
        await wait_for_pg_blocker(
            sessions,
            blocker=await _backend(facts),
            waiter=editor,
            work=editing,
            boundary="the edit to pass its base check",
        )
        yield editing


async def test_a_rename_that_commits_between_an_edit_s_check_and_its_write_is_kept(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, base = await _named_helper(sessions)

    async with sessions() as edit:
        async with (
            _edit_past_its_check(sessions, edit, tenant_id, base) as editing,
            hang_limit("the rename to commit"),
            sessions.begin() as rename,
        ):
            assert await rename_policy_keys(
                rename, tenant_id=tenant_id, old="helper", new="assistant"
            ) == ["agent_rules", "spaces"]
        with pytest.raises(PolicyMovedOn) as moved:
            await editing
        assert (moved.value.base, moved.value.now) == (1, 2)
        await edit.rollback()

    assert await _named_agents(sessions, tenant_id) == (
        ["assistant"],
        "assistant",
        [(1, "start"), (2, "agent helper renamed to assistant")],
    )
    _, facts, _ = await _committed_state(sessions, tenant_id)
    assert facts == (True, 4), "the refused edit's team room change is undone with it"


async def test_a_rename_there_and_back_refuses_an_edit_checked_before_it(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """The stored settings read the same again, but at revision 3, not the edit's 1."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, base = await _named_helper(sessions)

    async with sessions() as edit:
        async with (
            _edit_past_its_check(sessions, edit, tenant_id, base) as editing,
            hang_limit("both renames"),
        ):
            for old, new in (("helper", "assistant"), ("assistant", "helper")):
                async with sessions.begin() as rename:
                    await rename_policy_keys(rename, tenant_id=tenant_id, old=old, new=new)
        with pytest.raises(PolicyMovedOn) as moved:
            await editing
        assert (moved.value.base, moved.value.now) == (1, 3)

    assert await _named_agents(sessions, tenant_id) == (
        ["helper"],
        "helper",
        [
            (1, "start"),
            (2, "agent helper renamed to assistant"),
            (3, "agent assistant renamed to helper"),
        ],
    )


@pytest.mark.parametrize(("renamed", "latest"), [(False, 1), (True, 2)])
async def test_a_policy_deleted_after_an_edit_s_check_is_not_put_back(
    db_committing_engine: AsyncEngine, db_clean: None, renamed: bool, latest: int
) -> None:
    """A direct database edit takes none of the policy write locks and numbers no revision."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, base = await _named_helper(sessions)

    async with sessions() as edit:
        async with (
            _edit_past_its_check(sessions, edit, tenant_id, base) as editing,
            hang_limit("the policy to be deleted"),
        ):
            if renamed:
                async with sessions.begin() as rename:
                    await rename_policy_keys(
                        rename, tenant_id=tenant_id, old="helper", new="assistant"
                    )
            async with sessions.begin() as direct:
                await direct.execute(
                    text("DELETE FROM tenant_access_policies WHERE tenant_id = :t"),
                    {"t": tenant_id},
                )
        with pytest.raises(PolicyMovedOn) as moved:
            await editing
        assert (moved.value.base, moved.value.now) == (1, latest)
        await edit.rollback()

    no_row = "null"
    assert await _committed_state(sessions, tenant_id) == (no_row, (True, 4), latest)


async def _no_policy_yet(
    sessions: async_sessionmaker[AsyncSession],
) -> tuple[uuid.UUID, PolicyBase]:
    """A server without a policy whose room facts are complete, and the base an editor reads."""
    async with sessions.begin() as s:
        tenant_id = (await make_tenant(s)).id
        s.add(DiscordAudienceState(tenant_id=tenant_id, complete=True, generation=4))
    async with sessions() as s:
        _, base = await load_access_policy_and_revision(s, tenant_id=tenant_id)
    return tenant_id, base


async def _insert_directly(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, policy: str
) -> None:
    """A policy row written in the database itself: no policy write lock, no revision."""
    async with sessions.begin() as direct:
        await direct.execute(
            text(
                "INSERT INTO tenant_access_policies (tenant_id, policy)"
                " VALUES (:t, CAST(:policy AS jsonb))"
            ),
            {"t": tenant_id, "policy": policy},
        )


async def test_a_policy_inserted_after_a_first_edit_s_check_keeps_its_restrictions(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """No revision tells of the new row: only the insert meets it."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, base = await _no_policy_yet(sessions)

    async with sessions() as edit:
        async with (
            _edit_past_its_check(sessions, edit, tenant_id, base) as editing,
            hang_limit("the policy to be inserted"),
        ):
            await _insert_directly(sessions, tenant_id, '{"invoker_user_ids": ["u9"]}')
        with pytest.raises(PolicyMovedOn) as moved:
            await editing
        assert (moved.value.base, moved.value.now) == (0, 0)
        await edit.rollback()

    only_u9, no_revision = '{"invoker_user_ids": ["u9"]}', 0
    assert await _committed_state(sessions, tenant_id) == (only_u9, (True, 4), no_revision)


async def test_a_first_edit_does_not_bring_back_a_name_renamed_after_its_check(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """A policy that came and went leaves no row to conflict with, only the rename's revision."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, base = await _no_policy_yet(sessions)

    async with sessions() as edit:
        async with (
            _edit_past_its_check(sessions, edit, tenant_id, base) as editing,
            hang_limit("the policy to come and go"),
        ):
            await _insert_directly(sessions, tenant_id, _answers_with("helper").model_dump_json())
            async with sessions.begin() as rename:
                await rename_policy_keys(rename, tenant_id=tenant_id, old="helper", new="assistant")
            async with sessions.begin() as direct:
                await direct.execute(
                    text("DELETE FROM tenant_access_policies WHERE tenant_id = :t"),
                    {"t": tenant_id},
                )
        with pytest.raises(PolicyMovedOn) as moved:
            await editing
        assert (moved.value.base, moved.value.now) == (0, 1)
        await edit.rollback()

    no_row = "null"
    assert await _committed_state(sessions, tenant_id) == (no_row, (True, 4), 1)


async def _row_version(session: AsyncSession, tenant_id: uuid.UUID) -> tuple[str, str]:
    row = await session.execute(
        text(
            "SELECT xmin::text AS xmin, ctid::text AS ctid"
            " FROM tenant_access_policies WHERE tenant_id = :t"
        ),
        {"t": tenant_id},
    )
    xmin, ctid = row.one()
    return xmin, ctid


async def _refused_when(
    session: AsyncSession, change: str, between: str
) -> tuple[uuid.UUID, tuple[str, str], PolicyMovedOn]:
    """An edit that is refused because its own transaction runs `between` after its check: it
    drops a team room, which writes the room facts just before the policy, and a trigger there
    runs the statement. The tenant, the row's version as the edit read it and the refusal."""
    tenant_id = (await make_tenant(session)).id
    await seed_access_policy(
        session, tenant_id=tenant_id, policy=_answers_with("helper", team_room_ids=["1001"])
    )
    session.add(DiscordAudienceState(tenant_id=tenant_id, complete=True, generation=4))
    await session.flush()
    _, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    await session.execute(
        text(
            "CREATE FUNCTION between_check_and_write() RETURNS trigger LANGUAGE plpgsql"
            f" AS $$ BEGIN {between}; RETURN NULL; END $$"
        )
    )
    await session.execute(
        text(
            "CREATE TRIGGER between_check_and_write AFTER UPDATE ON discord_audience_state"
            " FOR EACH ROW EXECUTE FUNCTION between_check_and_write()"
        )
    )
    checked = await _row_version(session, tenant_id)
    with pytest.raises(PolicyMovedOn) as moved:
        if change == "set":
            await set_access_policy(
                session, tenant_id=tenant_id, policy=_answers_with("helper"), base=base
            )
        else:
            await clear_access_policy(session, tenant_id=tenant_id, base=base)
    assert (await _stored(session, tenant_id))["team_room_ids"] == ["1001"]
    return tenant_id, checked, moved.value


@pytest.mark.fresh_schema
@pytest.mark.parametrize("change", ["set", "clear"])
async def test_an_update_by_the_edit_s_own_transaction_after_its_check_refuses_it(
    db_session: AsyncSession, change: str
) -> None:
    """Two updates by one transaction can share their `xmin`; only `ctid` tells them apart."""
    tenant_id, checked, _ = await _refused_when(
        db_session,
        change,
        "UPDATE tenant_access_policies SET updated_at = now() WHERE tenant_id = NEW.tenant_id",
    )
    updated = await _row_version(db_session, tenant_id)
    assert updated[0] == checked[0], "the same transaction"
    assert updated[1] != checked[1], "another version of the row"


@pytest.mark.fresh_schema
@pytest.mark.parametrize("change", ["set", "clear"])
async def test_a_revision_numbered_after_an_edit_s_check_refuses_it(
    db_session: AsyncSession, change: str
) -> None:
    """PostgreSQL can give a later version of the row the `xmin` and `ctid` of an earlier one;
    the revisions numbered between them still tell."""
    tenant_id, checked, moved = await _refused_when(
        db_session,
        change,
        "INSERT INTO access_policy_revisions (tenant_id, rev) VALUES (NEW.tenant_id, 2)",
    )
    assert (moved.base, moved.now) == (1, 2)
    assert await _row_version(db_session, tenant_id) == checked, "the same version of the row"


@pytest.mark.parametrize("change", ["set", "clear"])
async def test_an_edit_of_a_policy_that_holds_a_long_decimal_is_not_refused(
    db_session: AsyncSession, change: str
) -> None:
    """PostgreSQL keeps every digit; Python reads the number back rounded."""
    tenant_id = await _old_row(
        db_session,
        {
            "spaces": {"team": {"member_roles": ["301"], "integrations": "LONG"}},
            "space_order": ["team"],
        },
    )
    await db_session.execute(
        text(
            "UPDATE tenant_access_policies"
            " SET policy = replace(policy::text, '\"LONG\"', '0.1234567890123456789')::jsonb"
        )
    )
    loaded, base = await load_access_policy_and_revision(db_session, tenant_id=tenant_id)
    assert loaded.spaces["team"]["integrations"] == 0.12345678901234568

    if change == "set":
        wanted = loaded.model_copy(update={"invoker_user_ids": ("u2",)})
        assert (
            await set_access_policy(db_session, tenant_id=tenant_id, policy=wanted, base=base) == 1
        )
        assert (await _stored(db_session, tenant_id))["invoker_user_ids"] == ["u2"]
    else:
        assert await clear_access_policy(db_session, tenant_id=tenant_id, base=base)
        assert await load_access_policy(db_session, tenant_id=tenant_id) == OPEN_ACCESS_POLICY


async def test_a_rename_that_starts_after_an_edit_s_write_waits_and_moves_what_it_stored(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, base = await _named_helper(sessions)

    async with sessions() as edit, sessions() as rename:
        await set_access_policy(
            edit,
            tenant_id=tenant_id,
            policy=_answers_with("helper", invoker_user_ids=["u2"]),
            base=base,
            why="edit",
        )
        renaming = asyncio.create_task(
            rename_policy_keys(rename, tenant_id=tenant_id, old="helper", new="assistant")
        )
        await wait_for_pg_blocker(
            sessions,
            blocker=await _backend(edit),
            work=renaming,
            boundary="the rename to wait for the edit",
        )
        await edit.commit()
        assert await renaming == ["agent_rules", "spaces"]
        await rename.commit()

    assert await _named_agents(sessions, tenant_id) == (
        ["assistant"],
        "assistant",
        [(1, "start"), (2, "edit"), (3, "agent helper renamed to assistant")],
    )
    async with sessions() as s:
        assert (await _stored(s, tenant_id))["invoker_user_ids"] == ["u2"], "the edit's own change"


@pytest.mark.parametrize("renamed", ["before the edit", "while the edit waits"])
@pytest.mark.parametrize("change", ["set", "clear"])
async def test_an_edit_that_starts_during_a_rename_waits_and_is_refused(
    db_committing_engine: AsyncEngine, db_clean: None, change: str, renamed: str
) -> None:
    """The waiting edit already holds the workspace row, and numbering the rename's revision
    checks its key to that row: "while the edit waits" shows the two do not deadlock."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, base = await _named_helper(sessions)

    async with sessions() as rename, sessions() as edit:

        async def move() -> None:
            assert await rename_policy_keys(
                rename, tenant_id=tenant_id, old="helper", new="assistant"
            ) == ["agent_rules", "spaces"]

        if renamed == "before the edit":
            await move()
        else:  # the rename's own first statement
            await rename.execute(
                text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t FOR UPDATE"),
                {"t": tenant_id},
            )
        editing = asyncio.create_task(
            set_access_policy(edit, tenant_id=tenant_id, policy=_answers_with("helper"), base=base)
            if change == "set"
            else clear_access_policy(edit, tenant_id=tenant_id, base=base)
        )
        await wait_for_pg_blocker(
            sessions,
            blocker=await _backend(rename),
            work=editing,
            boundary="the edit to wait for the rename",
        )
        if renamed == "while the edit waits":
            await move()
        await rename.commit()
        with pytest.raises(PolicyMovedOn) as moved:
            await editing
        assert (moved.value.base, moved.value.now) == (1, 2)
        await edit.commit()

    assert await _named_agents(sessions, tenant_id) == (
        ["assistant"],
        "assistant",
        [(1, "start"), (2, "agent helper renamed to assistant")],
    )


async def test_two_first_edits_of_a_workspace_without_a_policy_store_one(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """No policy row exists to lock: the policy write lock and the workspace row order them."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as s:
        tenant_id = (await make_tenant(s)).id
    async with sessions() as s:
        _, base = await load_access_policy_and_revision(s, tenant_id=tenant_id)
    assert base == PolicyBase(rev=0, digest="none")
    late = TenantAccessPolicy(invoker_user_ids=("u2",))

    async with sessions() as first, sessions() as second:
        assert (
            await set_access_policy(
                first, tenant_id=tenant_id, policy=_answers_with("helper"), base=base, why="first"
            )
            == 1
        )
        with pytest.raises(PolicyBusyError):
            await set_access_policy(second, tenant_id=tenant_id, policy=late, base=base)
        await second.rollback()
        await first.commit()
        with pytest.raises(PolicyMovedOn) as moved:
            await set_access_policy(second, tenant_id=tenant_id, policy=late, base=base)
        assert (moved.value.base, moved.value.now) == (0, 1)

    assert await _named_agents(sessions, tenant_id) == (["helper"], "helper", [(1, "first")])


ADMIN = Subject(is_admin=True, operator=True, platform_user_id="700000000000000111")
Edit = Callable[[async_sessionmaker[AsyncSession], uuid.UUID], Awaitable[object]]


async def _approval_gate(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> object:
    return await set_approval_gate(
        sm, tenant_id=tenant_id, platform="discord", target="C1", value="off", subject=ADMIN
    )


async def _category_rule(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> object:
    return await set_category_rule(
        sm, tenant_id=tenant_id, category_id="900", writers="none", subject=ADMIN
    )


async def _with_rules(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> None:
    """The set-up the clearing edits need, written before the test reads the revision: a
    thread's own rule and rules for two agents."""
    async with sm.begin() as session:
        await lock_access_policy(session, tenant_id=tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        policy = with_channel_rule(policy, "C1:171.2", ChannelRule(readers="inside"))
        for agent in ("scribe", "daimon"):
            policy = with_agent_rule(policy, agent, AgentRule(runs_in=("C1",)))
        await seed_access_policy(session, tenant_id=tenant_id, policy=policy)


async def _thread_rule(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> object:
    """`channel_settings`: a thread's own rule, cleared so it follows its channel again."""
    actor = ChannelActor(tenant_id=tenant_id, account_id=None, subject=ADMIN, surface="web")
    return await clear_thread_override(
        sm, actor, platform="slack", channel_id="C1", thread_id="C1:171.2", kind="thread_rule"
    )


async def _team_room(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> object:
    return await set_team_room(
        sm,
        tenant_id=tenant_id,
        platform="discord",
        channel_id="7001",
        on=True,
        subject=ADMIN,
        target=TeamRoomTarget(channel_type=0, name="team-room"),
    )


async def _invokers(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> object:
    async with sm.begin() as session:
        return await set_invokers(
            session,
            tenant_id=tenant_id,
            subject=ADMIN,
            platform="discord",
            user_ids=["700000000000000111"],
            base=await policy_base(session, tenant_id=tenant_id),
        )


async def _agent_rules(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> object:
    """What forgetting an archived agent and archiving a channel's copy write: the loaded
    policy without the agent's rules (`without_agent_rules`)."""
    async with sm.begin() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        return await seed_access_policy(
            session, tenant_id=tenant_id, policy=without_agent_rules(policy, ("scribe",))
        )


async def _rename(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> object:
    """An agent's rename, which moves its rules in the stored row itself."""
    async with sm.begin() as session:
        return await rename_policy_keys(session, tenant_id=tenant_id, old="daimon", new="default")


#: Every writer of the policy, by the file that writes it (found by `_writers`), and the edit
#: below that runs it, or why its edit is the same as one that runs. Each builds its change
#: from the loaded policy and saves it through `set_access_policy`, except the rename, which
#: rewrites the stored row's agent keys.
WRITERS: dict[str, str] = {
    "core/daimon/core/approval_gate.py": "approval_gate",
    "core/daimon/core/channel_rules.py": "category_rule",
    "core/daimon/core/channel_settings.py": "thread_rule",
    "core/daimon/core/team_rooms.py": "team_room",
    "core/daimon/core/workspace_settings.py": "invokers",
    "core/daimon/core/agent_ownership.py": "agent_rules",
    "core/daimon/core/stores/agent_rename.py": "rename",
    "core/daimon/core/connections/access.py": (
        "a connection shared with a Space: that Space's `mcp_servers` alone, by design "
        "(`core/tests/connections/test_declared.py`)"
    ),
    "adapters/cli/daimon/adapters/cli/commands/tenants.py": (
        "`daimon tenants access-policy set`: `model_validate` of the loaded policy's dump with "
        "the changes, as `invokers` writes"
    ),
    "adapters/cli/daimon/adapters/cli/commands/spaces.py": (
        "the Spaces file's apply, which writes the Spaces anew by design "
        "(`adapters/cli/tests/commands/test_spaces.py`)"
    ),
    "adapters/discord/daimon/adapters/discord/agent_setup/permissions_view.py": (
        "the setup roles: `model_copy` of the loaded policy with new role lists, as "
        "`approval_gate` writes"
    ),
}
EDITS: dict[str, Edit] = {
    "approval_gate": _approval_gate,
    "category_rule": _category_rule,
    "thread_rule": _thread_rule,
    "team_room": _team_room,
    "invokers": _invokers,
    "agent_rules": _agent_rules,
    "rename": _rename,
}


@pytest.mark.parametrize("edit", list(EDITS))
@pytest.mark.parametrize("policy", [OLD_POLICY, POPULATED_POLICY], ids=["list", "mapping"])
async def test_an_ordinary_edit_keeps_the_stored_spaces_exactly(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    edit: str,
    policy: dict[str, object],
) -> None:
    tenant_id = await _old_row(db_session, policy)
    await _with_rules(db_session_factory, tenant_id)
    db_session.expire_all()
    before = await policy_revision(db_session, tenant_id=tenant_id)
    expected = json.dumps(policy["spaces"], sort_keys=True)
    assert json.dumps((await _stored(db_session, tenant_id))["spaces"], sort_keys=True) == expected

    await EDITS[edit](db_session_factory, tenant_id)

    db_session.expire_all()
    assert await policy_revision(db_session, tenant_id=tenant_id) > before, "it wrote"
    stored = await _stored(db_session, tenant_id)
    assert json.dumps(stored["spaces"], sort_keys=True) == expected
    assert stored["space_order"] == ["team", "quiet"]


_ROOT = Path(__file__).resolve().parents[4]
_WRITES = frozenset({"set_access_policy", "TenantAccessPolicyRecord"})


def _writes_the_policy(source: str) -> bool:
    """A call of `set_access_policy`, or an `update(TenantAccessPolicyRecord)`."""
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        callee = node.func.attr if isinstance(node.func, ast.Attribute) else None
        callee = node.func.id if isinstance(node.func, ast.Name) else callee
        if callee == "set_access_policy":
            return True
        if callee == "update" and any(
            isinstance(arg, ast.Name) and arg.id == "TenantAccessPolicyRecord" for arg in node.args
        ):
            return True
    return False


def _writers() -> set[str]:
    """Every product file that writes the policy, but the store that defines the write."""
    found: set[str] = set()
    for path in (_ROOT / "packages").glob("**/daimon/**/*.py"):
        rel = path.relative_to(_ROOT / "packages").as_posix()
        if "/tests/" in rel or rel.startswith(
            ("testing/", "core/daimon/core/stores/access_policy")
        ):
            continue
        source = path.read_text()
        if _WRITES & set(re.findall(r"\w+", source)) and _writes_the_policy(source):
            found.add(rel)
    return found


def test_the_scan_finds_a_writer_by_either_write() -> None:
    assert _writes_the_policy("await store.set_access_policy(s, tenant_id=t, policy=p)")
    assert _writes_the_policy("await s.execute(update(TenantAccessPolicyRecord).values(x=1))")
    assert not _writes_the_policy("await load_access_policy(s, tenant_id=t)")


def test_every_writer_of_the_policy_has_an_edit_that_keeps_the_stored_spaces() -> None:
    assert _writers() == set(WRITERS), "a writer of the policy was added or removed"
    unknown = {f: c for f, c in WRITERS.items() if " " not in c and c not in EDITS}
    assert not unknown, unknown
