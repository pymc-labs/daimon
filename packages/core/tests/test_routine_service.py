"""The routine service: the checks every surface (chat tool, panels, web) shares."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from inspect import signature

import pytest
from anthropic import AsyncAnthropic
from daimon.core.access_policy import OPEN_ACCESS_POLICY, AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.authz import Place, Subject, build_subject
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME, MA_METADATA_KEY_TENANT
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.private_job import tools_digest
from daimon.core.private_job_words import PRIVATE_OWNER_REFUSAL
from daimon.core.routine_approval import private_run, revision_now
from daimon.core.routine_service import (
    NOT_FOUND,
    CallView,
    NewRoutine,
    Placement,
    RoutineCaller,
    RoutineChange,
    RoutineEnv,
    RoutineRefused,
    RoutineSource,
    create_routine,
    delete_routine,
    destination_channel_of,
    get_routine,
    list_routines,
    run_now,
    set_enabled,
    update_routine,
)
from daimon.core.rule_views import RuleViewer
from daimon.core.stores import agent_backends
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import RoutineDestinationKind
from daimon.core.stores.execution_grants import record_tools_digest
from daimon.core.stores.routines import claim_due_fireable
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import new_routine, new_routine_execution
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.config import BackendConfig
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import ma_model_config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


def test_routine_save_has_no_unused_web_marker() -> None:
    from daimon.core.stores.routines import update_routine as store_update_routine

    assert "on_web" not in RoutineCaller.__dataclass_fields__
    assert "by_owner_on_web" not in signature(store_update_routine).parameters


def _client(tenant_id: uuid.UUID, *names: str) -> AsyncAnthropic:
    agents = [
        ma_agent(
            id=f"ag_{name}",
            name=name,
            model=ma_model_config("claude-sonnet-4-6", speed="standard"),
            metadata={MA_METADATA_KEY_TENANT: str(tenant_id), MA_METADATA_KEY_NAME: name},
        ).model_dump(mode="json")
        for name in names
    ]
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _req, _m: list_response(agents))
    return build_fake_anthropic(router.dispatch)


def _caller(
    tenant_id: uuid.UUID,
    user: str | None = "u_owner",
    *,
    admin: bool = False,
    talking_to: str | None = "daimon",
    hold: TurnHold | None = None,
) -> RoutineCaller:
    return RoutineCaller(
        tenant_id=tenant_id,
        subject=build_subject(is_admin=admin, platform_user_id=user),
        platform="slack",
        is_admin=admin,
        hold=hold,
        own_agent_ids=frozenset(
            {derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=f"ag_{talking_to}")}
            if talking_to
            else set()
        ),
    )


async def _view() -> CallView:
    return CallView(viewer=RuleViewer(policy=OPEN_ACCESS_POLICY))


async def _required() -> bool:
    return True


def _env(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, **overrides: object
) -> RoutineEnv:
    base = RoutineEnv(
        sessionmaker=sessionmaker,
        anthropic=_client(tenant_id, "daimon", "other"),
        load_view=_view,
    )
    return RoutineEnv(**{**base.__dict__, **overrides})  # pyright: ignore[reportArgumentType]


def _new(**overrides: object) -> NewRoutine:
    fields: dict[str, object] = {
        "agent_name": "daimon",
        "cron_expr": "0 9 * * *",
        "timezone": "UTC",
        "trigger_message": "report",
    }
    return NewRoutine(**{**fields, **overrides})  # pyright: ignore[reportArgumentType]


async def _tenant(db_session: AsyncSession) -> uuid.UUID:
    tenant = await make_tenant(db_session, platform="slack")
    return tenant.id


async def test_private_job_requires_its_owner_private_chat(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    tenant_id = tenant.id
    with pytest.raises(RoutineRefused, match="A private job reports to your private chat"):
        await create_routine(
            _env(committing_sessionmaker, tenant_id),
            replace(_caller(tenant_id), platform="discord", attended_owner=True),
            _new(private=True, destination_kind="channel", destination_id="room"),
        )


@pytest.mark.parametrize("platform", ["slack", "teams"])
async def test_private_job_save_on_chat_app_without_private_delivery_uses_plain_words(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    platform: str,
) -> None:
    tenant = await make_tenant(db_session, platform=platform)
    await db_session.commit()
    env = _env(committing_sessionmaker, tenant.id)
    owner = replace(_caller(tenant.id, "42"), platform=platform, attended_owner=True)
    with pytest.raises(RoutineRefused, match="This chat app cannot deliver a private job"):
        await create_routine(env, owner, _new(private=True, destination_kind="dm"))
    shared = await create_routine(env, owner, _new())
    with pytest.raises(RoutineRefused, match="This chat app cannot deliver a private job"):
        await update_routine(
            env, owner, shared.id, RoutineChange(private=True, destination_kind="dm")
        )


async def test_owner_switches_private_job_and_bad_changes_are_refused(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await db_session.commit()
    tenant_id = tenant.id

    async def source(*_args: object) -> RoutineSource:
        return RoutineSource(channel_id="source")

    async def destination(*_args: object) -> Placement:
        return Placement(channel_id="123")

    env = _env(
        committing_sessionmaker,
        tenant_id,
        resolve_source=source,
        resolve_destination=destination,
    )
    owner = replace(_caller(tenant_id, "42"), platform="discord", attended_owner=True)
    shared = await create_routine(env, owner, _new(destination_kind="dm"))
    assert not shared.private

    private = await update_routine(env, owner, shared.id, RoutineChange(private=True))
    assert private.private
    with pytest.raises(RoutineRefused, match="Only the owner can make or switch a private job"):
        await update_routine(
            env, replace(owner, attended_owner=False), shared.id, RoutineChange(private=False)
        )
    with pytest.raises(RoutineRefused, match="Only the owner"):
        await update_routine(
            env,
            replace(
                owner, subject=build_subject(is_admin=True, platform_user_id="43"), is_admin=True
            ),
            shared.id,
            RoutineChange(private=False),
        )
    with pytest.raises(RoutineRefused, match="A private job reports to your private chat"):
        await update_routine(
            env,
            owner,
            shared.id,
            RoutineChange(destination_kind="channel", destination_id="123"),
        )
    shared_again = await update_routine(
        env,
        owner,
        shared.id,
        RoutineChange(private=False, destination_kind="channel", destination_id="123"),
    )
    assert not shared_again.private
    assert shared_again.destination_kind == "channel"


@pytest.mark.parametrize("private", [True, False])
async def test_chat_admin_private_switch_refuses_before_destination_or_agent_lookup(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    private: bool,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    row = await new_routine(
        db_session,
        tenant,
        created_by_user_id="42",
        agent_id="ag_daimon",
        destination_kind="dm",
    )
    await db_session.commit()
    lookups: list[str] = []

    async def destination(*_args: object) -> Placement:
        lookups.append("destination")
        return Placement(channel_id="123")

    router = MARouter()

    def agents(_req: object, _match: object) -> object:
        lookups.append("agent")
        return list_response([])

    router.add("GET", r"/v1/agents", agents)
    env = _env(
        committing_sessionmaker,
        tenant.id,
        resolve_destination=destination,
        anthropic=build_fake_anthropic(router.dispatch),
    )
    admin = replace(_caller(tenant.id, "43", admin=True), platform="discord")
    with pytest.raises(RoutineRefused) as refused:
        await update_routine(
            env,
            admin,
            row.id,
            RoutineChange(
                private=private,
                destination_kind="channel",
                destination_id="123",
                agent_name="other",
            ),
        )
    assert str(refused.value) == PRIVATE_OWNER_REFUSAL
    assert lookups == []


@pytest.mark.parametrize("private", [True, False])
@pytest.mark.parametrize("who", ["outside admin", "unattended owner"])
async def test_hidden_private_switch_has_the_same_answer_as_missing(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    private: bool,
    who: str,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    row = await new_routine(
        db_session,
        tenant,
        created_by_user_id="42",
        agent_id="ag_daimon",
        channel_id="closed",
        destination_kind="dm",
    )
    await db_session.commit()

    async def hidden_view() -> CallView:
        return CallView(
            viewer=RuleViewer(
                policy=TenantAccessPolicy(
                    channel_rules={"closed": ChannelRule(readers="own", writers="own")}
                )
            )
        )

    env = _env(committing_sessionmaker, tenant.id, load_view=hidden_view)
    caller = replace(
        _caller(tenant.id, "43" if who == "outside admin" else "42", admin=who == "outside admin"),
        platform="discord",
        attended_owner=False,
    )
    answers = []
    for routine_id in (row.id, uuid.uuid4()):
        with pytest.raises(RoutineRefused) as refused:
            await update_routine(env, caller, routine_id, RoutineChange(private=private))
        answers.append(str(refused.value))
    assert answers == [NOT_FOUND, NOT_FOUND]


async def test_private_job_refuses_an_agent_on_another_provider(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_daimon"),
        local=1,
        backend="openai",
        model="gpt-5.5",
        profile="openai.persistent_workspace",
        digest="openai",
        previous_local=None,
        agent_name="daimon",
        preview_digest="openai",
    )
    await db_session.commit()

    async def source(*_args: object) -> RoutineSource:
        return RoutineSource(channel_id="source")

    env = _env(committing_sessionmaker, tenant.id, resolve_source=source)
    owner = replace(_caller(tenant.id, "42"), platform="discord", attended_owner=True)
    with pytest.raises(RoutineRefused, match="A private job needs an agent on Claude"):
        await create_routine(env, owner, _new(destination_kind="dm", private=True))


@pytest.mark.parametrize(
    ("source_backend", "agent_backend", "allowed"),
    [("anthropic", "openai", False), ("openai", "anthropic", True)],
)
async def test_private_save_uses_the_agents_backend_not_its_source_channel(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    source_backend: str,
    agent_backend: str,
    allowed: bool,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    pin = (
        BackendConfig()
        if source_backend == "anthropic"
        else BackendConfig(backend="openai", profile="openai.persistent_workspace", model="gpt-5")
    )
    await set_channel_backend(db_session, channel_ref(tenant.id, "discord", "source"), pin)
    if agent_backend == "openai":
        await agent_backends.put_revision(
            db_session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_daimon"),
            local=1,
            backend="openai",
            model="gpt-5.5",
            profile="openai.persistent_workspace",
            digest="openai",
            previous_local=None,
            agent_name="daimon",
            preview_digest="openai",
        )
    await db_session.commit()

    async def source(*_args: object) -> RoutineSource:
        return RoutineSource(channel_id="source")

    env = _env(committing_sessionmaker, tenant.id, resolve_source=source)
    owner = replace(_caller(tenant.id, "42"), platform="discord", attended_owner=True)
    if allowed:
        assert (await create_routine(env, owner, _new(destination_kind="dm", private=True))).private
    else:
        with pytest.raises(RoutineRefused, match="A private job needs an agent on Claude"):
            await create_routine(env, owner, _new(destination_kind="dm", private=True))


async def test_private_job_can_pause_after_its_agent_moves_to_another_provider(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await db_session.commit()

    async def source(*_args: object) -> RoutineSource:
        return RoutineSource(channel_id="source")

    env = _env(committing_sessionmaker, tenant.id, resolve_source=source)
    owner = replace(_caller(tenant.id, "42"), platform="discord", attended_owner=True)
    row = await create_routine(env, owner, _new(destination_kind="dm", private=True))
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_daimon"),
        local=1,
        backend="openai",
        model="gpt-5.5",
        profile="openai.persistent_workspace",
        digest="openai",
        previous_local=None,
        agent_name="daimon",
        preview_digest="openai",
    )
    await db_session.commit()
    paused = await update_routine(env, owner, row.id, RoutineChange(enabled=False))
    assert not paused.enabled and paused.private
    for change in (
        RoutineChange(trigger_message="another task"),
        RoutineChange(cron_expr="0 10 * * *"),
        RoutineChange(enabled=True),
    ):
        with pytest.raises(RoutineRefused, match="A private job needs an agent on Claude"):
            await update_routine(env, owner, row.id, change)
    with pytest.raises(RoutineRefused, match="A private job needs an agent on Claude"):
        await set_enabled(env, owner, row.id, enabled=True)


async def test_private_job_can_pause_with_an_invalid_saved_destination(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await db_session.commit()

    async def source(*_args: object) -> RoutineSource:
        return RoutineSource(channel_id="source")

    env = _env(committing_sessionmaker, tenant.id, resolve_source=source)
    owner = replace(_caller(tenant.id, "42"), platform="discord", attended_owner=True)
    row = await create_routine(env, owner, _new(destination_kind="dm", private=True))
    await db_session.execute(
        text("UPDATE routines SET destination_kind = NULL, destination_id = NULL WHERE id = :id"),
        {"id": row.id},
    )
    await db_session.commit()
    paused = await update_routine(env, owner, row.id, RoutineChange(enabled=False))
    assert not paused.enabled and paused.private and paused.destination_kind is None


@pytest.mark.parametrize(
    "started_private", [True, False], ids=["private to shared", "shared to private"]
)
async def test_switch_during_a_run_keeps_the_starting_read_kind(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    started_private: bool,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await db_session.commit()

    async def source(*_args: object) -> RoutineSource:
        return RoutineSource(channel_id="source")

    env = _env(committing_sessionmaker, tenant.id, resolve_source=source)
    owner = replace(_caller(tenant.id, "42"), platform="discord", attended_owner=True)
    row = await create_routine(env, owner, _new(destination_kind="dm", private=started_private))
    execution = await new_routine_execution(
        db_session,
        tenant_id=tenant.id,
        routine_id=row.id,
        revision=await revision_now(db_session, row),
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    if started_private:
        assert await record_tools_digest(
            db_session, tenant.id, row.id, execution, tools_digest(None)
        )
    assert (
        await private_run(db_session, None, row, execution, started_private=started_private)
        is started_private
    )
    await db_session.commit()
    changed = await update_routine(env, owner, row.id, RoutineChange(private=not started_private))
    assert changed.private is not started_private
    assert not await private_run(
        db_session, None, changed, execution, started_private=started_private
    )
    next_execution = await new_routine_execution(
        db_session,
        tenant_id=tenant.id,
        routine_id=row.id,
        revision=await revision_now(db_session, changed),
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    if changed.private:
        assert await record_tools_digest(
            db_session, tenant.id, row.id, next_execution, tools_digest(None)
        )
    assert (
        await private_run(
            db_session, None, changed, next_execution, started_private=changed.private
        )
        is changed.private
    )


def test_destination_channel_by_platform() -> None:
    assert destination_channel_of("slack", "thread", "C0123ABC:1700000000.000100") == "C0123ABC"
    assert destination_channel_of("teams", "thread", "19:abc;messageid=9") == "19:abc"
    assert destination_channel_of("discord", "thread", "555") is None
    assert destination_channel_of("discord", "channel", "555") == "555"
    assert destination_channel_of("slack", None, None) is None


async def test_create_stamps_owner_and_next_fire(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    row = await create_routine(_env(db_session_factory, tenant_id), _caller(tenant_id), _new())
    assert row.created_by_user_id == "u_owner"
    assert row.agent_id == "ag_daimon"
    assert row.next_fire_at is not None


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"timezone": "Mars/Phobos"}, "unknown timezone"),
        ({"cron_expr": "not cron"}, "invalid cron"),
        ({"agent_name": "ghost"}, "no agent named"),
        ({"destination_kind": "channel"}, "together"),
        ({"destination_kind": "thread", "destination_id": "C0123ABC"}, "invalid destination_id"),
    ],
)
async def test_create_refuses_bad_input(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    overrides: dict[str, object],
    message: str,
) -> None:
    tenant_id = await _tenant(db_session)
    with pytest.raises(RoutineRefused, match=message):
        await create_routine(
            _env(db_session_factory, tenant_id), _caller(tenant_id), _new(**overrides)
        )


async def test_create_needs_a_platform_user(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    with pytest.raises(RoutineRefused, match="platform user identity"):
        await create_routine(
            _env(db_session_factory, tenant_id), _caller(tenant_id, user=None), _new()
        )


async def test_held_credential_saves_no_routine(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    hold = TurnHold(platform="slack", channel_id="C0123ABC", client=True)
    with pytest.raises(RoutineRefused, match="held to the channel"):
        await create_routine(
            _env(db_session_factory, tenant_id), _caller(tenant_id, hold=hold), _new()
        )


async def test_member_may_not_schedule_another_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    env = _env(db_session_factory, tenant_id)
    with pytest.raises(RoutineRefused, match="only an admin can schedule it"):
        await create_routine(env, _caller(tenant_id), _new(agent_name="other"))
    row = await create_routine(
        env, _caller(tenant_id, "u_admin", admin=True), _new(agent_name="other")
    )
    assert row.agent_name == "other", "an admin may schedule any agent"


async def test_channel_agent_may_be_scheduled_into_its_channel(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)

    async def resolve(kind: RoutineDestinationKind, destination_id: str) -> Placement:
        return Placement(channel_id=destination_id.partition(":")[0])

    async def answers_with(channel_id: str) -> str | None:
        return "other"

    env = _env(
        db_session_factory,
        tenant_id,
        resolve_destination=resolve,
        channel_agent_name=answers_with,
    )
    row = await create_routine(
        env,
        _caller(tenant_id),
        _new(agent_name="other", destination_kind="channel", destination_id="C0123ABC"),
    )
    assert row.channel_id == "C0123ABC"
    assert (row.destination_kind, row.destination_id) == ("channel", "C0123ABC")


async def test_destination_needs_a_resolver(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    with pytest.raises(RoutineRefused, match="can't be set here"):
        await create_routine(
            _env(db_session_factory, tenant_id),
            _caller(tenant_id),
            _new(destination_kind="channel", destination_id="C0123ABC"),
        )


async def test_thread_spend_counts_against_its_channel(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)

    async def resolve(kind: RoutineDestinationKind, destination_id: str) -> Placement:
        return Placement(channel_id=destination_id, parent_channel_id="C0123ABC")

    row = await create_routine(
        _env(db_session_factory, tenant_id, resolve_destination=resolve),
        _caller(tenant_id),
        _new(destination_kind="thread", destination_id="C0123ABC:1700000000.000100"),
    )
    assert row.channel_id == "C0123ABC"


async def test_required_destination_and_origin_budget(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    with pytest.raises(RoutineRefused, match="No destination"):
        await create_routine(
            _env(db_session_factory, tenant_id, require_destination=_required),
            _caller(tenant_id),
            _new(),
        )

    async def origin_budget() -> str | None:
        return "C0999ZZZ"

    row = await create_routine(
        _env(db_session_factory, tenant_id, origin_budget_channel=origin_budget),
        _caller(tenant_id),
        _new(),
    )
    assert row.channel_id == "C0999ZZZ"


async def test_only_the_owner_or_an_admin_changes_a_routine(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    await db_session.commit()
    env = _env(committing_sessionmaker, tenant_id)
    row = await create_routine(env, _caller(tenant_id), _new())
    other = _caller(tenant_id, "u_other")
    admin = _caller(tenant_id, "u_admin", admin=True)

    for call in (
        get_routine(env, other, row.id),
        update_routine(env, other, row.id, RoutineChange(trigger_message="x")),
        set_enabled(env, other, row.id, enabled=False),
        delete_routine(env, other, row.id),
    ):
        with pytest.raises(RoutineRefused) as refused:
            await call
        assert str(refused.value) == NOT_FOUND, "a non-owner learns nothing about the routine"

    assert await list_routines(env, other) == []
    assert [r.id for r in await list_routines(env, admin)] == [row.id]
    changed = await update_routine(env, admin, row.id, RoutineChange(trigger_message="new"))
    assert changed.trigger_message == "new"


async def test_pause_resume_and_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    env = _env(db_session_factory, tenant_id)
    owner = _caller(tenant_id)
    row = await create_routine(env, owner, _new())
    paused = await set_enabled(env, owner, row.id, enabled=False)
    assert (paused.enabled, paused.next_fire_at) == (False, None)
    resumed = await set_enabled(env, owner, row.id, enabled=True)
    assert resumed.enabled is True
    assert resumed.next_fire_at is not None
    await delete_routine(env, owner, row.id)
    with pytest.raises(RoutineRefused, match=NOT_FOUND):
        await get_routine(env, owner, row.id)


async def test_run_now_makes_the_routine_due_and_the_schedule_carries_on(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    await db_session.commit()
    now = datetime(2030, 5, 6, 10, 30, tzinfo=UTC)
    seen: list[str] = []

    async def on_change(_session: AsyncSession, happened: str, _row: object) -> None:
        seen.append(happened)

    env = _env(committing_sessionmaker, tenant_id, now=lambda: now, on_change=on_change)
    owner = _caller(tenant_id)
    row = await create_routine(env, owner, _new())
    assert row.next_fire_at is not None and row.next_fire_at > now

    due = await run_now(env, owner, row.id)

    assert due.next_fire_at == now, "the scheduler picks routines by their next-run time"
    assert seen == ["created", "run_now"]
    async with committing_sessionmaker() as session, session.begin():
        [claimed] = await claim_due_fireable(session, now=now + timedelta(seconds=30))
        assert claimed.id == row.id
    async with committing_sessionmaker() as session:
        after = await get_routine(env, owner, row.id)
    assert after.next_fire_at == datetime(2030, 5, 7, 9, 0, tzinfo=UTC), (
        "after the run the routine's own schedule is next"
    )


async def test_only_the_owner_or_an_admin_runs_a_routine_now(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    await db_session.commit()
    env = _env(committing_sessionmaker, tenant_id)
    row = await create_routine(env, _caller(tenant_id), _new())

    with pytest.raises(RoutineRefused) as refused:
        await run_now(env, _caller(tenant_id, "u_other"), row.id)
    assert str(refused.value) == NOT_FOUND
    with pytest.raises(RoutineRefused) as ownerless:
        await run_now(env, _caller(tenant_id, None), row.id)
    assert str(ownerless.value) == NOT_FOUND

    assert (await run_now(env, _caller(tenant_id, "u_admin", admin=True), row.id)).id == row.id


async def test_a_paused_routine_is_not_run_now(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)
    await db_session.commit()
    env = _env(committing_sessionmaker, tenant_id)
    owner = _caller(tenant_id)
    row = await create_routine(env, owner, _new())
    await set_enabled(env, owner, row.id, enabled=False)

    with pytest.raises(RoutineRefused, match="paused"):
        await run_now(env, owner, row.id)
    assert (await get_routine(env, owner, row.id)).next_fire_at is None


async def test_update_recomputes_next_fire_and_clears_destination(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _tenant(db_session)

    async def resolve(kind: RoutineDestinationKind, destination_id: str) -> Placement:
        return Placement(channel_id=destination_id)

    env = _env(db_session_factory, tenant_id, resolve_destination=resolve)
    owner = _caller(tenant_id)
    row = await create_routine(
        env, owner, _new(destination_kind="channel", destination_id="C0123ABC")
    )
    changed = await update_routine(
        env, owner, row.id, RoutineChange(cron_expr="30 4 * * *", clear_destination=True)
    )
    assert changed.next_fire_at != row.next_fire_at
    assert changed.destination_kind is None
    assert changed.channel_id == "C0123ABC", "spend keeps counting against the same channel"
    with pytest.raises(RoutineRefused, match="cannot be combined"):
        await update_routine(
            env,
            owner,
            row.id,
            RoutineChange(
                clear_destination=True, destination_kind="channel", destination_id="C0456DEF"
            ),
        )


def test_placement_budget_channel() -> None:
    assert Placement(channel_id="T1", parent_channel_id="C0123ABC").budget_channel_id == "C0123ABC"
    assert Placement(channel_id="C0123ABC").budget_channel_id == "C0123ABC"
    assert Place(channel_id="C0123ABC").channel_id == "C0123ABC"


async def test_save_reads_live_roles_only_for_a_role_gated_agent(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Saving a routine for an agent with no roles reads nothing from the platform."""
    # A role rule makes an edit list agents while it holds its transaction.
    sessionmaker = async_sessionmaker(bind=db_committing_engine, expire_on_commit=False)
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        await set_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(agent_rules={"other": AgentRule(invoker_role_ids=("123",))}),
        )
    env = _env(sessionmaker, tenant.id)
    reads: list[str] = []
    live_roles: tuple[str, ...] = ("123",)

    async def fresh() -> Subject:
        reads.append("read")
        return Subject(
            is_admin=True,
            platform_user_id="u_admin",
            role_ids=live_roles,
            verified_membership=True,
            membership_fresh=True,
        )

    caller = replace(_caller(tenant.id, "u_admin", admin=True), fresh_subject=fresh)
    plain = await create_routine(env, caller, _new())
    await update_routine(env, caller, plain.id, RoutineChange(trigger_message="x"))
    assert reads == [], "an agent with no roles needs no live read"

    gated = await create_routine(env, caller, _new(agent_name="other"))
    await update_routine(env, caller, gated.id, RoutineChange(trigger_message="x"))
    assert reads == ["read", "read"], "each save of a role-gated agent reads roles live"

    live_roles = ()
    with pytest.raises(RoutineRefused, match="limited to certain roles"):
        await create_routine(env, caller, _new(agent_name="other"))
    with pytest.raises(RoutineRefused, match="limited to certain roles"):
        await update_routine(env, caller, gated.id, RoutineChange(trigger_message="y"))


async def test_a_surface_that_cannot_read_roles_says_so(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessionmaker = async_sessionmaker(bind=db_committing_engine, expire_on_commit=False)
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        await set_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(agent_rules={"other": AgentRule(invoker_role_ids=("123",))}),
        )
    caller = _caller(tenant.id, "u_admin", admin=True)
    assert caller.fresh_subject is None
    with pytest.raises(RoutineRefused, match="cannot be checked here"):
        await create_routine(_env(sessionmaker, tenant.id), caller, _new(agent_name="other"))
