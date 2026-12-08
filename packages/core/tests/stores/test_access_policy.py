"""Store for the per-tenant access policy: open when absent, closed when unreadable."""

from __future__ import annotations

import gc
from collections.abc import Callable, Iterator

import pytest
from daimon.core._models import Tenant
from daimon.core.access_policy import OPEN_ACCESS_POLICY, TenantAccessPolicy
from daimon.core.features.deployment import env_features
from daimon.core.features.snapshot import CACHE
from daimon.core.provider_keys import default_enabled_backends
from daimon.core.stores import access_policy as store
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    clear_access_policy,
    load_access_policy,
    set_access_policy,
)
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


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


#: Valid JSON nested 300 deep, as a column may hold it.
DEEP = "[" * 300 + "0" + "]" * 300


@pytest.mark.parametrize(
    "stored",
    [f'{{"member_guest_ids": {DEEP}}}', f'{{"dm_memory_read_only": {DEEP}}}'],
    ids=["member-guests", "dm-memory"],
)
async def test_a_key_the_policy_no_longer_reads_is_ignored_whatever_it_holds(
    db_session: AsyncSession, stored: str
) -> None:
    """A key an older build stored and the policy now drops is ignored, even when it holds
    JSON nested deep: the row loads as the policy it would be without it."""
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": stored},
    )
    assert await load_access_policy(db_session, tenant_id=tenant.id) == OPEN_ACCESS_POLICY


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


@pytest.mark.parametrize(
    ("backends", "explicit", "readable"),
    [
        ('{"anthropic": true}', True, False),
        ("null", True, False),
        (DEEP, True, False),
        ("null", False, True),
        ('{"anthropic": true}', False, True),
        (DEEP, False, True),
    ],
    ids=[
        "chosen-object",
        "chosen-null",
        "chosen-deep",
        "unchosen-null",
        "unchosen-object",
        "unchosen-deep",
    ],
)
async def test_a_chosen_backend_list_counts_as_stored_and_an_unchosen_one_not_at_all(
    db_session: AsyncSession, backends: str, explicit: bool, readable: bool
) -> None:
    """An admin's chosen backend list is checked as its column holds it: an object, even one
    naming a provider, JSON null or JSON nested deep makes the row unreadable, never a list
    of its keys or another kind of error. A list nobody chose gives way to the deployment's
    default, whatever the column holds."""
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy, enabled_backends, "
            "enabled_backends_explicit) VALUES (:t, '{}'::jsonb, CAST(:b AS jsonb), :e)"
        ),
        {"t": tenant.id, "b": backends, "e": explicit},
    )
    if not readable:
        with pytest.raises(AccessPolicyUnreadable):
            await load_access_policy(db_session, tenant_id=tenant.id)
        return
    policy = await load_access_policy(db_session, tenant_id=tenant.id)
    assert (policy.enabled_backends, policy.backends_explicit) == (
        default_enabled_backends(),
        False,
    )


@pytest.fixture
def audience_hold(monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[str], None]]:
    """Sets the server's audience mode at the deployment tier."""

    def set_mode(mode: str) -> None:
        monkeypatch.setenv("DAIMON_FEATURES__AUDIENCE_HOLD", mode)
        env_features.cache_clear()
        CACHE.clear()

    yield set_mode
    monkeypatch.delenv("DAIMON_FEATURES__AUDIENCE_HOLD", raising=False)
    env_features.cache_clear()
    CACHE.clear()


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_each_load_checks_roles_against_the_workspace_as_it_is_then(
    db_session: AsyncSession, audience_hold: Callable[[str], None], mode: str
) -> None:
    """Role access is checked against the workspace's row on every load, never one an
    earlier load in the transaction read: once the server's id is a listed role (its
    @everyone), the next load in the same transaction refuses."""
    audience_hold(mode)
    tenant = await make_tenant(db_session, workspace_id="100")
    roles = TenantAccessPolicy(invoker_role_ids=("901",))
    await set_access_policy(db_session, tenant_id=tenant.id, policy=roles)
    assert (await load_access_policy(db_session, tenant_id=tenant.id)).invoker_role_ids == ("901",)
    row = await db_session.get(Tenant, tenant.id)
    assert row is not None
    row.external_id = "901"
    await db_session.flush()
    with pytest.raises(AccessPolicyUnreadable, match="unsupported role"):
        await load_access_policy(db_session, tenant_id=tenant.id)


async def test_a_load_while_a_refusal_is_held_reads_the_record_it_refused(
    db_session: AsyncSession,
) -> None:
    """The session keeps a record only while something holds it, and a refusal holds the
    stored record it refused. A load made while that refusal is held reads the record as the
    refused load did, not a change written since without the ORM; once it is let go, the
    next load reads the row as it is."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T100")
    write = "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
    await db_session.execute(text(write), {"t": tenant.id, "p": '{"invoker_role_ids": ["901"]}'})
    with pytest.raises(AccessPolicyUnreadable, match="unsupported role") as held:
        await load_access_policy(db_session, tenant_id=tenant.id)
    nulled = "UPDATE tenant_access_policies SET policy = 'null'::jsonb WHERE tenant_id = :t"
    await db_session.execute(text(nulled), {"t": tenant.id})
    with pytest.raises(AccessPolicyUnreadable, match="unsupported role"):
        await load_access_policy(db_session, tenant_id=tenant.id)
    del held
    gc.collect()
    with pytest.raises(AccessPolicyUnreadable, match="can't be read"):
        await load_access_policy(db_session, tenant_id=tenant.id)


#: A change written without the ORM after a load whose room facts could not be read: the
#: refusal (None: none) of a load while that error is held, and of one after it is let go.
HELD_FACTS_ERROR = {
    "workspace": ("UPDATE tenants SET external_id = '901' WHERE id = :t", None, "unsupported role"),
    "stored": (
        "UPDATE tenant_access_policies SET policy = 'null'::jsonb WHERE tenant_id = :t",
        "can't be read",
        "can't be read",
    ),
}


@pytest.mark.parametrize("changed", sorted(HELD_FACTS_ERROR))
async def test_a_load_while_a_failed_facts_read_is_held_reads_the_workspace_it_read(
    db_session: AsyncSession,
    audience_hold: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
    changed: str,
) -> None:
    """A load whose room facts cannot be read holds the workspace record its computed rules
    were read with, and no longer the stored record, whose policy it had decided. A load
    made while that error is held checks roles against the workspace as that load read it
    and reads the stored row as it is; once the error is let go, both as they are."""
    change, while_held, after = HELD_FACTS_ERROR[changed]
    audience_hold("on")
    tenant = await make_tenant(db_session, workspace_id="100")
    roles = TenantAccessPolicy(invoker_role_ids=("901",))
    await set_access_policy(db_session, tenant_id=tenant.id, policy=roles)
    await db_session.commit()
    readable = store.read_status

    async def unreadable(*_: object, **__: object) -> None:
        raise RuntimeError("the room facts cannot be read")

    monkeypatch.setattr(store, "read_status", unreadable)
    with pytest.raises(RuntimeError) as held:
        await load_access_policy(db_session, tenant_id=tenant.id)
    monkeypatch.setattr(store, "read_status", readable)
    await db_session.execute(text(change), {"t": tenant.id})
    if while_held is None:
        assert (await load_access_policy(db_session, tenant_id=tenant.id)).invoker_role_ids == (
            "901",
        )
    else:
        with pytest.raises(AccessPolicyUnreadable, match=while_held):
            await load_access_policy(db_session, tenant_id=tenant.id)
    del held
    gc.collect()
    with pytest.raises(AccessPolicyUnreadable, match=after):
        await load_access_policy(db_session, tenant_id=tenant.id)


@pytest.mark.parametrize(
    ("mode", "first", "again"), [("off", 1, 1), ("shadow", 2, 1), ("on", 2, 1)]
)
async def test_a_load_reads_the_workspace_for_its_roles_and_once_a_transaction_for_its_rules(
    db_session: AsyncSession,
    audience_hold: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    first: int,
    again: int,
) -> None:
    """A policy that names roles looks the workspace up on each load to check them; with the
    audience mode not off, the first load in a transaction looks it up again for the room
    rules, and a later load reuses what that one read."""
    audience_hold(mode)
    tenant = await make_tenant(db_session, workspace_id="100")
    roles = TenantAccessPolicy(invoker_role_ids=("901",))
    await set_access_policy(db_session, tenant_id=tenant.id, policy=roles)
    await db_session.commit()  # the write loaded the policy too: start a fresh transaction
    looked_up: list[object] = []
    get = db_session.get

    async def counted(entity: type[Tenant], ident: object) -> Tenant | None:
        looked_up.append(entity)
        return await get(entity, ident)

    monkeypatch.setattr(db_session, "get", counted)
    await load_access_policy(db_session, tenant_id=tenant.id)
    assert looked_up == [Tenant] * first
    looked_up.clear()
    await load_access_policy(db_session, tenant_id=tenant.id)
    assert looked_up == [Tenant] * again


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
