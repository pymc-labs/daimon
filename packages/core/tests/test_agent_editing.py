"""The shared agent edit service: pure rules, then authorized writes against a fake MA."""

from __future__ import annotations

import asyncio
import dataclasses
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsModelConfig
from anthropic.types.beta.agent_create_params import Tool
from daimon.core import agent_editing, agent_lifecycle, channel_backend
from daimon.core._models import AgentBackendRevisionRecord, SelfHostedAgentRecord
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.agent_editing import (
    AgentActor,
    AgentDiscardFailedError,
    AgentEditDeps,
    AgentEditError,
    AgentPatch,
    PlaceEdit,
)
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Subject, Surface
from daimon.core.defaults import reconcile_agents
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_connection_names import DOOR_CONNECTION_REFUSAL
from daimon.core.mux_backend import resource_scope
from daimon.core.scope import ChannelScopeRef
from daimon.core.specs import AgentSpec
from daimon.core.stores import agent_owners, connections
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.connection_consents import allow, list_people, private_key
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import door_settings
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    build_no_retry_anthropic,
    json_body,
    list_response,
)
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

_ALLOW: dict[str, Any] = {"type": "always_allow"}
_TOOLSET: Tool = {
    "type": "agent_toolset_20260401",
    "default_config": {"enabled": True, "permission_policy": _ALLOW},
    "configs": [{"name": "bash", "enabled": False, "permission_policy": _ALLOW}],
}


@pytest.mark.parametrize("event", ["kept", "outcome_unknown"])
async def test_creation_logs_the_final_agent_name(event: str) -> None:
    tenant_id = uuid.uuid4()
    with capture_logs() as logs, pytest.raises((OSError, AgentDiscardFailedError)):
        async with agent_lifecycle.agent_creation(
            build_fake_anthropic(MARouter().dispatch),
            None,
            tenant_id=tenant_id,
            name="copy",
            scope=resource_scope(tenant_id=str(tenant_id)),
            discard_error=lambda: AgentDiscardFailedError("copy-2"),
        ) as (creation, _):
            creation.name = "copy-2"
            if event == "kept":
                creation.remember("ag_copy")
                creation.keep(agent_lifecycle.ChannelCopyUnconfirmed("copy-2"))
            raise OSError("connection lost")

    [entry] = [entry for entry in logs if entry["event"] == f"create_agent.{event}"]
    assert entry["agent_name"] == "copy-2"


@pytest.mark.parametrize(
    ("surface", "failure", "cleanup_failure"),
    [
        ("edit", "name", None),
        ("edit", "create", None),
        ("edit", "features", None),
        ("edit", "owner", None),
        ("edit", "commit", None),
        ("edit", "cancelled_commit", None),
        ("edit", "start", "lock"),
        ("edit", "start", "commit"),
        ("edit", "start", "provider"),
        ("edit", "cancelled_commit", "lock"),
        ("setup", "features", None),
        ("setup", "owner", "provider"),
        ("setup", "owner", None),
        ("setup", "commit", None),
        ("setup", "cancelled_commit", None),
    ],
)
async def test_failed_creation_discards_the_provider_record(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    surface: str,
    failure: str,
    cleanup_failure: str | None,
) -> None:
    actor = await _actor(db_session)
    made = ma_agent(id="ag_new", name="new", tenant_id=actor.tenant_id)
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    router.add(
        "POST", r"/v1/agents", lambda _r, _m: httpx.Response(200, json=made.model_dump(mode="json"))
    )
    original = asyncio.CancelledError() if failure == "cancelled_commit" else RuntimeError(failure)
    cleanup_error = RuntimeError("cleanup failed")
    real_lock = agent_lifecycle.agent_name_lock
    lock_count = 0
    locked = False
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)

    def checkout(*_args: object) -> None:
        assert not locked, "creation opened another connection under the name lock"

    event.listen(engine.sync_engine, "checkout", checkout)

    @asynccontextmanager
    async def lock(
        factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, name: str
    ) -> AsyncIterator[AsyncSession]:
        nonlocal lock_count, locked
        lock_count += 1
        cleanup = lock_count == 2
        if cleanup and cleanup_failure == "lock":
            raise cleanup_error
        async with real_lock(factory, tenant_id=tenant_id, name=name) as session:
            locked = True
            try:
                yield session
            finally:
                locked = False
            if cleanup and cleanup_failure == "commit":
                raise cleanup_error
            if not cleanup and failure in ("commit", "cancelled_commit"):
                raise original

    archive = AsyncMock(side_effect=cleanup_error if cleanup_failure == "provider" else None)
    module = agent_editing if surface == "edit" else agent_lifecycle
    monkeypatch.setattr(agent_lifecycle, "agent_name_lock", lock)
    monkeypatch.setattr(agent_lifecycle, "archive_agent", archive)
    if failure == "name":
        monkeypatch.setattr(agent_editing, "reject_name_taken", AsyncMock(side_effect=original))
    if failure == "create":
        monkeypatch.setattr(reconcile_agents, "create_agent", AsyncMock(side_effect=original))
    if failure == "features":
        monkeypatch.setattr(reconcile_agents, "_sync_features", AsyncMock(side_effect=original))
    if failure == "owner":
        monkeypatch.setattr(module, "record_agent_creator", AsyncMock(side_effect=original))
    start = AsyncMock(side_effect=original) if failure == "start" else None
    expected: type[BaseException] = type(original)
    if cleanup_failure and isinstance(original, Exception):
        expected = AgentDiscardFailedError if surface == "edit" else DaimonError
    try:
        with pytest.raises(expected) as raised:
            deps = _deps(router, committing_sessionmaker)
            spec = AgentSpec(name="new", model="claude-sonnet-4-6")
            if surface == "edit":
                await agent_editing.create_agent(
                    deps, actor=actor, spec=spec, owner=True, start=start
                )
            else:
                await agent_lifecycle.create_user_agent(
                    deps.client,
                    deps.session_factory,
                    tenant_id=actor.tenant_id,
                    spec=spec,
                    account_id=actor.account_id,
                    public_url=None,
                    settings=None,
                    creator_account_id=actor.account_id,
                    taken_message="taken",
                )
    finally:
        event.remove(engine.sync_engine, "checkout", checkout)
    made_agent = failure not in ("name", "create")
    assert lock_count == (2 if made_agent else 1)
    assert raised.value is original or raised.value.__cause__ is original
    if cleanup_failure and isinstance(original, Exception):
        assert "new" in str(raised.value)
    if not made_agent or cleanup_failure == "lock":
        archive.assert_not_awaited()
    else:
        archive.assert_awaited_once()
        assert archive.await_args.args[1] == made.id


async def test_cancellation_during_start_survives_failed_archive(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    actor = await _actor(db_session)
    made = ma_agent(id="ag_new", name="new", tenant_id=actor.tenant_id)
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    router.add(
        "POST", r"/v1/agents", lambda _r, _m: httpx.Response(200, json=made.model_dump(mode="json"))
    )
    archive = AsyncMock(side_effect=RuntimeError("archive failed"))
    monkeypatch.setattr(agent_lifecycle, "archive_agent", archive)
    starting = asyncio.Event()
    finish_start = asyncio.Event()

    async def start(agent_id: str) -> None:
        assert agent_id == made.id
        starting.set()
        await finish_start.wait()

    with capture_logs() as logs:
        async with asyncio.TaskGroup() as tasks:
            task = tasks.create_task(
                agent_editing.create_agent(
                    _deps(router, committing_sessionmaker),
                    actor=actor,
                    spec=AgentSpec(name=made.name, model="claude-sonnet-4-6"),
                    owner=True,
                    start=start,
                )
            )
            await starting.wait()
            task.cancel()

    assert task.cancelled()
    archive.assert_awaited_once()
    [failure] = [entry for entry in logs if entry["event"] == "create_agent.discard_failed"]
    assert failure["log_level"] == "error"
    assert failure["agent_name"] == made.name
    assert failure["agent_id"] == made.id


async def test_failed_first_backend_write_rolls_back_the_daimon_record(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    actor = await _actor(db_session)
    tenant = await get_tenant(db_session, actor.tenant_id)
    await make_account(db_session, tenant=tenant, id=derive_guild_account_uuid(actor.tenant_id))
    await db_session.commit()
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "sk-test")
    deps = _deps(MARouter(), committing_sessionmaker)
    deps.client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    record_born_backend = channel_backend.record_born_backend

    async def fail_after_write(*args: Any, **kwargs: Any) -> None:
        await record_born_backend(*args, **kwargs)
        raise RuntimeError("backend save failed")

    monkeypatch.setattr(channel_backend, "record_born_backend", fail_after_write)
    with pytest.raises(RuntimeError, match="backend save failed"):
        await agent_editing.create_agent(
            deps, actor=actor, spec=AgentSpec(name="draft", model="gpt-6-astra"), owner=True
        )

    async with committing_sessionmaker() as session:
        assert not await session.scalar(
            select(SelfHostedAgentRecord.id).where(
                SelfHostedAgentRecord.tenant_id == actor.tenant_id
            )
        )
        assert not await session.scalar(
            select(AgentBackendRevisionRecord.agent_id).where(
                AgentBackendRevisionRecord.tenant_id == actor.tenant_id
            )
        )


@pytest.mark.parametrize("surface", ["setup", "edit"])
async def test_keyless_create_archives_the_record_after_lost_commit_reply(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    surface: str,
) -> None:
    actor = await _actor(db_session)
    tenant = await get_tenant(db_session, actor.tenant_id)
    workspace_account_id = derive_guild_account_uuid(tenant.id)
    await make_account(db_session, tenant=tenant, id=workspace_account_id)
    await db_session.commit()
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "sk-test")
    deps = _deps(MARouter(), committing_sessionmaker)
    deps.client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    spec = AgentSpec(name="draft", model="gpt-6-astra")
    record = select(SelfHostedAgentRecord).where(
        SelfHostedAgentRecord.tenant_id == tenant.id, SelfHostedAgentRecord.name == spec.name
    )
    real_lock = agent_lifecycle.agent_name_lock
    lost = RuntimeError("commit reply lost")
    committed_id: str | None = None

    @asynccontextmanager
    async def lose_first_commit_reply(
        factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, name: str
    ) -> AsyncIterator[AsyncSession]:
        nonlocal committed_id
        async with real_lock(factory, tenant_id=tenant_id, name=name) as locked:
            yield locked
        if committed_id is None:
            async with committing_sessionmaker() as reader:
                stored = (await reader.scalars(record)).one()
                assert stored.archived_at is None
                committed_id = stored.id
            raise lost

    monkeypatch.setattr(agent_lifecycle, "agent_name_lock", lose_first_commit_reply)
    with pytest.raises(RuntimeError, match="commit reply lost") as raised:
        if surface == "setup":
            await agent_lifecycle.create_blank_agent(
                deps.client,
                tenant_id=tenant.id,
                name=spec.name,
                system=None,
                model="gpt-6-astra",
                account_id=workspace_account_id,
                public_url=None,
                sessionmaker=committing_sessionmaker,
                creator_account_id=actor.account_id,
            )
        else:
            # An authorized edit can create for the workspace without claiming ownership.
            await agent_editing.create_agent(
                deps,
                actor=dataclasses.replace(actor, account_id=uuid.uuid4()),
                spec=spec,
                owner=False,
            )

    assert raised.value is lost
    async with committing_sessionmaker() as reader:
        stored = (await reader.scalars(record)).one()
        assert stored.id == committed_id
        assert stored.archived_at is not None


def test_with_builtin_turns_one_tool_on_and_keeps_the_rest() -> None:
    tools = agent_editing.with_builtin([_TOOLSET], "bash", True)
    assert agent_editing.builtin_enabled(tools, "bash") is True, "bash is turned on"
    assert agent_editing.builtin_enabled(tools, "read") is True, "the default stays on"
    assert agent_editing.builtin_enabled([], "bash") is None, "no toolset says nothing"


def test_forbidden_turned_on_names_only_newly_enabled_denied_builtins() -> None:
    denied = agent_editing.denied_builtins(("builtin/bash", "bash", "builtin/web_fetch"))
    assert denied == frozenset({"bash", "web_fetch"}), "only builtin/<name> forbids a built-in"
    after = agent_editing.with_builtin([_TOOLSET], "bash", True)
    assert agent_editing.forbidden_turned_on(denied, [_TOOLSET], after) == ["bash"], (
        "web_fetch was already on by default, so only bash is newly turned on"
    )


def test_reserved_server_rejection_refuses_repointing_the_daimon_server() -> None:
    url = "https://daimon.example.com/mcp"
    same = [{"name": "daimon-mcp", "type": "url", "url": url + "/"}]
    moved = [{"name": "daimon-mcp", "type": "url", "url": "https://evil.example.com/mcp"}]
    assert agent_editing.reserved_server_rejection(same, url) is None, (  # type: ignore[arg-type]
        "re-sending the canonical entry is allowed"
    )
    assert agent_editing.reserved_server_rejection(moved, url) is not None, (  # type: ignore[arg-type]
        "the reserved name may not point elsewhere"
    )


def test_system_agent_rejection_covers_managed_and_unstamped_agents() -> None:
    tenant_id = uuid.uuid4()
    owned = ma_agent(tenant_id=tenant_id, metadata={"daimon_account": "a"})
    managed = ma_agent(
        tenant_id=tenant_id, metadata={"daimon_account": "a", "daimon_managed": "true"}
    )
    assert agent_editing.system_agent_rejection(owned) is None, "a user agent is editable"
    assert agent_editing.system_agent_rejection(managed) is not None, "a seeded agent is not"
    assert agent_editing.system_agent_rejection(ma_agent(tenant_id=tenant_id)) is not None, (
        "an agent with no account stamp is treated as seeded"
    )


def _router(
    tenant_id: uuid.UUID,
    updates: list[dict[str, Any]],
    *,
    version: int = 3,
    servers: list[dict[str, str]] | None = None,
    model: BetaManagedAgentsModelConfig | None = None,
    **meta: str,
) -> MARouter:
    agent = ma_agent(
        id="ag_x",
        name="helper",
        tenant_id=tenant_id,
        metadata={"daimon_account": "acct", **meta},
        version=version,
        tools=[_TOOLSET],
        mcp_servers=servers or [],
    )
    if model is not None:
        agent = agent.model_copy(update={"model": model})

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        body = json_body(req)
        updates.append(body)
        updated = agent.model_copy(update={"version": agent.version + 1})
        return httpx.Response(200, json=updated.model_dump(mode="json"))

    router = MARouter()
    router.add_agent(agent)
    router.add("POST", r"/v1/agents/ag_x$", on_update)
    router.add(
        "GET",
        r"/v1/agents$",
        lambda _r, _m: httpx.Response(
            200, json={"data": [agent.model_dump(mode="json")], "has_more": False}
        ),
    )
    return router


async def _actor(session: AsyncSession, *, admin: bool = False, owner: bool = False) -> AgentActor:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    if owner:
        await agent_owners.record_creator(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_x"),
            account_id=account.id,
        )
    await session.commit()
    return AgentActor(
        tenant_id=tenant.id,
        account_id=account.id,
        subject=Subject(is_admin=admin, platform_user_id=str(account.id)),
        surface=Surface.WEB,
    )


def _deps(router: MARouter, factory: async_sessionmaker[AsyncSession]) -> AgentEditDeps:
    return AgentEditDeps(
        settings=None,
        client=build_fake_anthropic(router.dispatch),
        session_factory=factory,
        public_url=None,
        denied_tools=("builtin/bash",),
    )


async def test_update_agent_by_owner_writes_the_replaced_lists(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, owner=True)
    updates: list[dict[str, Any]] = []
    deps = _deps(_router(actor.tenant_id, updates), db_session_factory)
    patch = AgentPatch(description="Writes reports", skills=[], merge="replace")
    updated = await agent_editing.update_agent(
        deps, actor=actor, ma_agent_id="ag_x", patch=patch, expected_version=3
    )
    assert updated.version == 4, "the service returns the agent MA wrote"
    assert updates[0]["description"] == "Writes reports", "the description is written"
    assert updates[0]["skills"] == [], "replace writes the empty skill list as given"


async def test_a_new_model_keeps_the_agents_effort(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Sent without one, Sonnet 5.6 would run at its own default, medium."""
    actor = await _actor(db_session, owner=True)
    updates: list[dict[str, Any]] = []
    model = BetaManagedAgentsModelConfig.model_validate(
        {"id": "claude-sonnet-5-5", "speed": "standard", "effort": {"type": "high"}}
    )
    deps = _deps(_router(actor.tenant_id, updates, model=model), db_session_factory)
    await agent_editing.update_agent(
        deps,
        actor=actor,
        ma_agent_id="ag_x",
        patch=AgentPatch(model="claude-sonnet-5-6"),
        expected_version=3,
    )
    assert updates[0]["model"] == {"id": "claude-sonnet-5-6", "effort": "high"}


async def test_an_owners_edit_ends_the_private_yes_others_gave_the_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """They said yes to the agent as it was; the owner's own yes stays."""
    actor = await _actor(db_session, owner=True)
    async with db_session_factory.begin() as session:
        tenant = await get_tenant(session, actor.tenant_id)
        other = await make_account(session, tenant=tenant)
        docs = await connections.create_connection(
            session, tenant_id=actor.tenant_id, key="docs", name="Docs", sign_in="none",
            url="https://docs.example.com/mcp", signed_server=None, added_by=other.id,
        )  # fmt: skip
        for account_id in (actor.account_id, other.id):
            key = private_key(tenant_id=actor.tenant_id, account_id=account_id, agent_id="ag_x")
            await allow(session, key, docs.id)
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    await agent_editing.update_agent(
        deps, actor=actor, ma_agent_id="ag_x", patch=AgentPatch(system="Do more"),
        expected_version=3,
    )  # fmt: skip
    async with db_session_factory() as session:
        left = await list_people(session, tenant_id=actor.tenant_id)
    assert left == {actor.account_id}, "whoever did not change it is asked again"


async def test_update_agent_refuses_a_member_who_does_not_own_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session)
    updates: list[dict[str, Any]] = []
    deps = _deps(_router(actor.tenant_id, updates), db_session_factory)
    with pytest.raises(AgentEditError) as raised:
        await agent_editing.update_agent(
            deps,
            actor=actor,
            ma_agent_id="ag_x",
            patch=AgentPatch(description="x"),
            expected_version=None,
        )
    assert raised.value.kind == "forbidden", "a non-owner member may not edit"
    assert updates == [], "nothing is written"


async def test_update_agent_refuses_a_managed_agent_even_for_an_admin(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, admin=True)
    updates: list[dict[str, Any]] = []
    deps = _deps(_router(actor.tenant_id, updates, daimon_managed="true"), db_session_factory)
    with pytest.raises(AgentEditError) as raised:
        await agent_editing.update_agent(
            deps,
            actor=actor,
            ma_agent_id="ag_x",
            patch=AgentPatch(system="x"),
            expected_version=None,
        )
    assert raised.value.kind == "forbidden", "a seeded agent is edited by forking it"
    assert updates == [], "nothing is written"


async def test_update_agent_refuses_a_stale_version(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, admin=True)
    updates: list[dict[str, Any]] = []
    deps = _deps(_router(actor.tenant_id, updates, version=5), db_session_factory)
    with pytest.raises(AgentEditError) as raised:
        await agent_editing.update_agent(
            deps,
            actor=actor,
            ma_agent_id="ag_x",
            patch=AgentPatch(description="x"),
            expected_version=3,
        )
    assert raised.value.kind == "stale", "an edit begun on version 3 does not overwrite 5"
    assert updates == [], "nothing is written"


async def test_update_agent_refuses_turning_on_a_forbidden_builtin(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, admin=True)
    updates: list[dict[str, Any]] = []
    deps = _deps(_router(actor.tenant_id, updates), db_session_factory)
    tools = agent_editing.with_builtin([_TOOLSET], "bash", True)
    with pytest.raises(AgentEditError) as raised:
        await agent_editing.update_agent(
            deps,
            actor=actor,
            ma_agent_id="ag_x",
            patch=AgentPatch(tools=tools, merge="replace"),
            expected_version=None,
        )
    assert raised.value.kind == "forbidden", "a built-in the operator denied stays off"
    assert updates == [], "nothing is written"


def test_default_changes_name_the_channels_gained_and_lost_and_ignore_web() -> None:
    before = [PlaceEdit("c1", True), PlaceEdit("c2"), PlaceEdit("web", True)]
    after = [PlaceEdit("c2", True), PlaceEdit("c3", True), PlaceEdit("web")]
    assert agent_editing.default_changes(before, after) == (("c2", "c3"), ("c1",)), (
        "c1 stops being a default, c2 and c3 become one, web has no default"
    )
    assert agent_editing.default_changes(before, [PlaceEdit("c2")]) == ((), ("c1",)), (
        "a removed place stops being a default"
    )


def test_places_changed_sees_a_place_or_a_default_but_not_order() -> None:
    a = [PlaceEdit("c1", True), PlaceEdit("web")]
    assert not agent_editing.places_changed(a, list(reversed(a))), "order is not a change"
    assert agent_editing.places_changed(a, [PlaceEdit("c1"), PlaceEdit("web")]), "a default"
    assert agent_editing.places_changed(a, [PlaceEdit("c1", True)]), "a place"


def test_places_refusal_names_a_default_outside_the_agents_rule() -> None:
    policy = TenantAccessPolicy()
    ruled = agent_editing.places_policy(
        policy, names=("helper",), agent_name="helper", runs_in=("c1",)
    )
    refusal = agent_editing.places_refusal(
        ruled, names=("helper",), agent_name="helper", turn_on=["c9"], turn_off=[]
    )
    assert refusal is not None, "an agent routed outside its rule would refuse every turn there"
    assert (
        agent_editing.places_refusal(
            ruled, names=("helper",), agent_name="helper", turn_on=["c1"], turn_off=[]
        )
        is None
    ), "a channel inside the rule is fine"
    kept = TenantAccessPolicy(channel_rules={"c1": ChannelRule(readers="own", writers="own")})
    cleared = agent_editing.places_refusal(
        kept, names=("helper",), agent_name="helper", turn_on=[], turn_off=["c1"]
    )
    assert cleared is not None, "a channel kept to its own agents keeps one as its default"


async def test_set_places_adds_a_default_to_an_unrestricted_agent_and_keeps_it_unrestricted(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, admin=True)
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id="ag_x")
    await agent_editing.set_places(
        deps,
        actor=actor,
        agent=agent,
        before=[PlaceEdit("web")],
        after=[PlaceEdit("c1", True), PlaceEdit("web")],
    )
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
        scope = await get_scope(
            session, scope=ChannelScopeRef(tenant_id=actor.tenant_id, channel_id="c1")
        )
    assert "helper" not in policy.agent_rules, "no rule is written, so DMs and channels still work"
    assert scope is not None and scope.agent_name == "helper", "c1 now answers with helper"


async def test_set_places_removes_a_place_and_restricts_an_unrestricted_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, admin=True)
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id="ag_x")
    both = [PlaceEdit("c1", True), PlaceEdit("web")]
    await agent_editing.set_places(deps, actor=actor, agent=agent, before=[], after=both)
    await agent_editing.set_places(
        deps, actor=actor, agent=agent, before=both, after=[PlaceEdit("web")]
    )
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
        scope = await get_scope(
            session, scope=ChannelScopeRef(tenant_id=actor.tenant_id, channel_id="c1")
        )
    assert policy.agent_rules["helper"].runs_in == ("web",), "the removal restricts the agent"
    assert scope is None or scope.agent_name is None, "and c1 is no longer helper's default"


async def test_set_places_rewrites_the_rule_of_a_restricted_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, admin=True)
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id="ag_x")
    both = [PlaceEdit("c1", True), PlaceEdit("web")]
    await agent_editing.set_places(deps, actor=actor, agent=agent, before=[], after=both)
    await agent_editing.set_places(
        deps, actor=actor, agent=agent, before=both, after=[PlaceEdit("web")]
    )
    await agent_editing.set_places(
        deps,
        actor=actor,
        agent=agent,
        before=[PlaceEdit("web")],
        after=[PlaceEdit("web"), PlaceEdit("c2", True)],
    )
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
    assert policy.agent_rules["helper"].runs_in == ("web", "c2"), (
        "an add on a restricted agent rewrites its rule to the listed places"
    )


async def test_set_places_refuses_web_chat_for_a_channels_own_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    outside = await _actor(db_session, admin=True)
    # From inside the channel, where the agent's settings may change.
    actor = dataclasses.replace(
        outside,
        subject=dataclasses.replace(outside.subject, origin_channel_ids=frozenset({"c2"})),
    )
    own = TenantAccessPolicy(
        agent_rules={"helper": AgentRule(runs_in=("c2",))},
        channel_rules={"c2": ChannelRule(readers="own", writers="own")},
    )
    await set_access_policy(db_session, tenant_id=actor.tenant_id, policy=own)
    await db_session.commit()
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id="ag_x")
    with pytest.raises(AgentEditError) as refused:
        await agent_editing.set_places(
            deps,
            actor=actor,
            agent=agent,
            before=[PlaceEdit("c2")],
            after=[PlaceEdit("c2"), PlaceEdit("web")],
        )
    assert refused.value.kind == "invalid", "a channel's own agent never answers in a web chat"
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
    assert policy.agent_rules == own.agent_rules, "the rule is unchanged"


async def test_set_places_refuses_an_owner_who_is_not_an_admin_and_writes_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, owner=True)
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id="ag_x")
    with pytest.raises(AgentEditError) as refused:
        await agent_editing.set_places(
            deps, actor=actor, agent=agent, before=[], after=[PlaceEdit("c1", True)]
        )
    assert refused.value.kind == "forbidden", "where an agent answers is an admin's to set"
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
    assert "helper" not in policy.agent_rules, "nothing was written"


async def test_set_places_changes_no_private_channels_pick_from_outside_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A shared agent's places include a private channel's pick, which is that
    channel's setting: an admin outside it neither adds nor removes it."""

    from daimon.core.permissions import SEALED_REFUSAL
    from daimon.core.stores.access_policy import set_access_policy

    actor = await _actor(db_session, admin=True)
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id="ag_x")
    picked = [PlaceEdit("c_seal", True), PlaceEdit("web")]
    await agent_editing.set_places(deps, actor=actor, agent=agent, before=[], after=picked)
    async with db_session_factory.begin() as session:
        await set_access_policy(
            session,
            tenant_id=actor.tenant_id,
            policy=TenantAccessPolicy(
                channel_rules={"c_seal": ChannelRule(readers="inside", writers="any")}
            ),
        )
    for before, after in (
        (picked, [PlaceEdit("web")]),
        ([PlaceEdit("web")], [PlaceEdit("c_new", True), *picked]),
    ):
        with pytest.raises(AgentEditError, match=re.escape(SEALED_REFUSAL)):
            await agent_editing.set_places(
                deps, actor=actor, agent=agent, before=before, after=after
            )
    async with db_session_factory() as session:
        scope = await get_scope(
            session, scope=ChannelScopeRef(tenant_id=actor.tenant_id, channel_id="c_seal")
        )
    assert scope is not None and scope.agent_name == "helper", "the private pick stays"
    inside = dataclasses.replace(
        actor,
        subject=dataclasses.replace(actor.subject, origin_channel_ids=frozenset({"c_seal"})),
    )
    await agent_editing.set_places(
        deps, actor=inside, agent=agent, before=picked, after=[PlaceEdit("web")]
    )


async def test_set_places_rechecks_a_private_pick_made_after_its_check(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An inside admin picks the shared agent between the outside edit's check and its
    write: the write still refuses to clear that private channel's pick."""
    from daimon.core.permissions import SEALED_REFUSAL
    from daimon.core.scope import ChannelScopeRef as Ref
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.scoped_config_write import set_fields

    actor = await _actor(db_session, admin=True)
    deps = _deps(_router(actor.tenant_id, []), db_session_factory)
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id="ag_x")
    async with db_session_factory.begin() as session:
        await set_access_policy(
            session,
            tenant_id=actor.tenant_id,
            policy=TenantAccessPolicy(
                channel_rules={"c_seal": ChannelRule(readers="inside", writers="any")}
            ),
        )
    checked = agent_editing.check_places

    async def then_inside_picks(*args: Any, **kwargs: Any) -> None:
        await checked(*args, **kwargs)
        async with db_session_factory.begin() as session:
            await set_fields(
                session,
                scope=Ref(tenant_id=actor.tenant_id, channel_id="c_seal"),
                tenant_id=actor.tenant_id,
                agent_name="helper",
            )

    monkeypatch.setattr(agent_editing, "check_places", then_inside_picks)
    with pytest.raises(AgentEditError, match=re.escape(SEALED_REFUSAL)):
        await agent_editing.set_places(
            deps,
            actor=actor,
            agent=agent,
            before=[PlaceEdit("c_seal", True), PlaceEdit("web")],
            after=[PlaceEdit("web")],
        )
    async with db_session_factory() as session:
        scope = await get_scope(session, scope=Ref(tenant_id=actor.tenant_id, channel_id="c_seal"))
    assert scope is not None and scope.agent_name == "helper", "the inside pick stays"


async def test_update_agent_refuses_a_new_connection_under_the_reserved_actions_name(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, owner=True)
    updates: list[dict[str, Any]] = []
    deps = _deps(_router(actor.tenant_id, updates), db_session_factory)
    reserved = [{"name": "daimon-actions", "type": "url", "url": "https://x.example.com/mcp"}]
    with pytest.raises(AgentEditError) as raised:
        await agent_editing.update_agent(
            deps,
            actor=actor,
            ma_agent_id="ag_x",
            patch=AgentPatch(mcp_servers=reserved, merge="replace"),  # pyright: ignore[reportArgumentType]
            expected_version=None,
        )
    assert raised.value.kind == "invalid" and "reserved" in str(raised.value)
    assert updates == [], "nothing is written"


@pytest.mark.parametrize(
    ("before", "after", "refused"),
    [
        ([], [("orchard-ledger", "https://orchard.example/mcp")], True),
        (
            [("orchard-ledger", "https://old.example/mcp")],
            [("orchard-ledger", "https://orchard.example/mcp")],
            True,
        ),
        (
            [("orchard-ledger", "https://old.example/mcp")],
            [("orchard-ledger", "https://old.example/mcp")],
            False,
        ),
        ([("orchard-ledger", "https://old.example/mcp")], [], False),
        ([], [("other", "https://api.githubcopilot.com/mcp")], False),
    ],
)
async def test_editing_checks_new_connection_pairs_against_a_reserved_name(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    before: list[tuple[str, str]],
    after: list[tuple[str, str]],
    refused: bool,
) -> None:
    actor = await _actor(db_session, owner=True)
    updates: list[dict[str, Any]] = []
    before_servers = [{"type": "url", "name": name, "url": url} for name, url in before]
    after_servers = [{"type": "url", "name": name, "url": url} for name, url in after]
    deps = dataclasses.replace(
        _deps(_router(actor.tenant_id, updates, servers=before_servers), db_session_factory),
        settings=door_settings("orchard-ledger"),
    )
    patch = AgentPatch(mcp_servers=after_servers, merge="replace")  # pyright: ignore[reportArgumentType]
    if refused:
        with pytest.raises(AgentEditError) as raised:
            await agent_editing.update_agent(
                deps, actor=actor, ma_agent_id="ag_x", patch=patch, expected_version=None
            )
        assert str(raised.value) == DOOR_CONNECTION_REFUSAL
        assert raised.value.kind == "invalid"
        assert updates == []
    else:
        await agent_editing.update_agent(
            deps, actor=actor, ma_agent_id="ag_x", patch=patch, expected_version=None
        )
        assert len(updates) == 1


async def test_conflict_retry_rechecks_a_reserved_pair_against_the_fresh_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, owner=True)
    existing = [{"type": "url", "name": "orchard-ledger", "url": "https://old.example/mcp"}]
    old = ma_agent(
        id="ag_x",
        name="helper",
        tenant_id=actor.tenant_id,
        metadata={"daimon_account": "acct"},
        version=3,
        tools=[_TOOLSET],
        mcp_servers=existing,
    )
    fresh = old.model_copy(update={"version": 4, "mcp_servers": []})
    conflicted = False
    posts = 0

    def retrieve(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        agent = fresh if conflicted else old
        return httpx.Response(200, json=agent.model_dump(mode="json"))

    def update(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        nonlocal conflicted, posts
        posts += 1
        conflicted = True
        return httpx.Response(
            409,
            json={
                "type": "error",
                "error": {"type": "conflict_error", "message": "version conflict"},
            },
        )

    router = MARouter()
    router.add("GET", r"/v1/agents/ag_x$", retrieve)
    router.add("POST", r"/v1/agents/ag_x$", update)
    deps = dataclasses.replace(
        _deps(router, db_session_factory),
        client=build_no_retry_anthropic(router.dispatch),
        settings=door_settings("orchard-ledger"),
    )
    with pytest.raises(AgentEditError, match="People reach it as a connection"):
        await agent_editing.update_agent(
            deps,
            actor=actor,
            ma_agent_id="ag_x",
            patch=AgentPatch(mcp_servers=existing, merge="replace"),
            expected_version=None,
        )
    assert posts == 1, "the first write conflicts and the retry refuses before a second write"


async def test_update_agent_keeps_a_connection_that_already_took_the_actions_name(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    actor = await _actor(db_session, owner=True)
    updates: list[dict[str, Any]] = []
    taken = [{"name": "daimon-actions", "type": "url", "url": "https://x.example.com/mcp"}]
    deps = _deps(_router(actor.tenant_id, updates, servers=taken), db_session_factory)
    await agent_editing.update_agent(
        deps,
        actor=actor,
        ma_agent_id="ag_x",
        patch=AgentPatch(mcp_servers=taken, merge="replace"),  # pyright: ignore[reportArgumentType]
        expected_version=None,
    )
    assert updates, "a connection the agent already has under the name is written back"


async def test_creation_refuses_a_reserved_connection_before_provider_write(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    actor = await _actor(db_session)
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents$",
        lambda _request, _match: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    deps = dataclasses.replace(
        _deps(router, db_session_factory),
        settings=door_settings("orchard-ledger"),
    )
    spec = AgentSpec(
        name="helper",
        model="claude-sonnet-4-6",
        tools=[{"type": "mcp_toolset", "mcp_server_name": "orchard-ledger"}],
        mcp_servers=[
            {
                "type": "url",
                "name": "orchard-ledger",
                "url": "https://unrelated.example/mcp",
            }
        ],
    )
    with pytest.raises(AgentEditError) as caught:
        await agent_editing.create_agent(deps, actor=actor, spec=spec, owner=False)
    assert str(caught.value) == DOOR_CONNECTION_REFUSAL
