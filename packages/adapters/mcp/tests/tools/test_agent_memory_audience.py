"""Private hosted turns can write personal memory unless the whole turn is read-only."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
import structlog.testing
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import agent_memory as tools
from daimon.core import host_memory
from daimon.core.agent_chat_turns import agent_chat_scope
from daimon.core.features.deployment import env_features
from daimon.core.host_memory import HostMemoryPlace, choose_store
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.stores.domain import FeatureTarget, Role, TurnOriginRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.turn_hold import TurnHold
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.settings_mock import bare_settings
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from mcp.types import TextContent
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity

DM = "dm:fictional-1"
ROOM = "room-thread"


def _origin(
    tenant: uuid.UUID,
    account: uuid.UUID,
    thread: str,
    *,
    read_only: bool,
    attended: bool = True,
    record: str = "ma_agent",
    platform: str = "discord",
    parent: str = "channel",
) -> TurnOriginRow:
    return TurnOriginRow(
        id=uuid.uuid4(),
        tenant_id=tenant,
        account_id=account,
        chat_session_id="signed-session",
        memory_read_only=read_only,
        human_invocation=True,
        attended=attended,
        platform=platform,
        parent_channel_id=parent,
        thread_id=thread,
        responder_ma_agent_id=record,
        responder_name="Agent",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        created_at=datetime.now(UTC),
        expires_at=datetime.now(UTC),
    )


class _Session:
    async def __aenter__(self) -> object:
        return object()

    async def __aexit__(self, *_: object) -> None:
        return None


async def _open(
    monkeypatch: pytest.MonkeyPatch,
    *,
    mode: str,
    thread: str,
    read_only: bool = False,
    switch: bool = False,
    personal: bool = False,
    selfhosted: bool = False,
    chat_personal: bool | None = None,
    record: str = "ma_agent",
    keyed: bool = True,
    step: bool = False,
    platform: str = "discord",
    parent: str = "channel",
    routine: bool = False,
    write: bool = False,
    personal_on: bool = True,
    hold: TurnHold | None = None,
) -> HostMemoryPlace:
    tenant, account = uuid.uuid4(), uuid.uuid4()
    auth: AuthIdentity = auth_identity(
        account,
        tenant,
        role=Role.USER,
        platform=platform,
        chat_agent_id=derive_agent_uuid(tenant_id=tenant, ma_agent_id=record),
        no_confirmation_surface=not selfhosted,
        anthropic_disabled=selfhosted,
        host_builtins=routine,
        hold=hold,
        **({"workflow_run_id": uuid.uuid4(), "execution_id": uuid.uuid4()} if step else {}),
        # A routine's fire signs itself on every provider.
        **({"routine_id": uuid.uuid4(), "execution_id": uuid.uuid4()} if routine else {}),
    )
    runtime = cast(
        "McpRuntime",
        SimpleNamespace(client=object(), settings=object(), session_factory=_Session),
    )

    async def read_mode(*_: object, **__: object) -> str:
        return mode

    def on(key: str) -> bool:
        return {"dm_memory_read_only": switch, "memory_personal": personal_on}.get(key, True)

    monkeypatch.setattr(host_memory, "audience_mode", read_mode)

    def configured(_client: object) -> bool:
        return keyed

    monkeypatch.setattr(tools, "anthropic_configured", configured)
    monkeypatch.setattr(
        tools,
        "require_turn_origin",
        AsyncMock(
            return_value=_origin(
                tenant,
                account,
                thread,
                read_only=read_only,
                attended=chat_personal is None and not routine,
                record=record,
                platform=platform,
                parent=parent,
            )
        ),
    )
    if chat_personal is not None:
        # An agent chat turn: unattended, its conversation opened with or without it.
        chat = SimpleNamespace(account_id=account, personal_memory=chat_personal)
        monkeypatch.setattr(tools.conversations, "get", AsyncMock(return_value=chat))  # pyright: ignore[reportPrivateImportUsage]
    if step:
        found = AsyncMock(return_value=SimpleNamespace(personal=False, subject=None))
        monkeypatch.setattr(tools, "bound_step", found)
    monkeypatch.setattr(tools, "resolve_features", AsyncMock(return_value=SimpleNamespace(on=on)))
    memory = await tools.open_host_memory(
        runtime, auth, origin_context_id="origin", personal=personal
    )
    if write:
        assert await tools._answer(memory.create("/test.md", "note")) == "Saved /test.md."  # pyright: ignore[reportPrivateUsage]
    return cast("Any", memory)._place  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    ("mode", "thread", "read_only", "switch", "expected"),
    [
        ("on", DM, False, False, True),
        ("on", ROOM, False, False, False),
        ("shadow", DM, False, False, True),
        ("off", DM, False, False, True),
        ("off", DM, False, True, True),
        ("off", ROOM, True, False, True),
        ("on", ROOM, True, False, True),
    ],
    ids=["on-dm", "on-room", "shadow-dm", "off-dm", "switch-dm", "narrow-room", "on-narrow-room"],
)
async def test_a_dm_turns_shared_memory_follows_the_mode(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    thread: str,
    read_only: bool,
    switch: bool,
    expected: bool,
) -> None:
    place = await _open(monkeypatch, mode=mode, thread=thread, read_only=read_only, switch=switch)
    assert place.read_only is expected
    personal = await _open(
        monkeypatch, mode=mode, thread=thread, read_only=read_only, switch=switch, personal=True
    )
    assert personal.read_only is (read_only or (thread == DM and (switch or mode == "on")))


@pytest.mark.parametrize(
    ("platform", "parent", "thread", "private"),
    [
        ("discord", "channel", DM, True),
        ("slack", "D123", "1234.5678", True),
        ("teams", "chat", "19:abc@unq.gbl.spaces", True),
        ("discord", "channel", ROOM, False),
    ],
    ids=["discord-dm", "slack-dm", "teams-one-to-one", "room"],
)
async def test_hosted_memory_writes_in_chats(
    monkeypatch: pytest.MonkeyPatch, platform: str, parent: str, thread: str, private: bool
) -> None:
    store = SimpleNamespace(records=AsyncMock(return_value=[]), create=AsyncMock(return_value=True))
    monkeypatch.setattr(host_memory.HostMemory, "_store", AsyncMock(return_value=store))

    async def write(*, personal: bool) -> None:
        await _open(
            monkeypatch,
            mode="off",
            platform=platform,
            parent=parent,
            thread=thread,
            write=True,
            personal=personal,
        )

    if private:
        with pytest.raises(
            ToolError, match="shared memory is read-only in private chats.*Use personal memory"
        ):
            await write(personal=False)
        store.create.assert_not_awaited()
    else:
        await write(personal=False)
    await write(personal=True)
    assert store.create.await_count == (1 if private else 2)


@pytest.mark.parametrize("selfhosted", [False, True], ids=["provider", "selfhosted"])
@pytest.mark.parametrize(
    ("read_only", "personal_on", "refusal"),
    [
        (False, True, "shared memory is read-only in private chats.*Use personal memory"),
        (False, False, r"shared memory is read-only in private chats\.$"),
        (True, True, r"^Memory is read-only here\.$"),
    ],
    ids=["private", "personal-off", "all-read-only"],
)
async def test_web_memory_refuses_shared_writes_and_ignores_the_dm_only_switch(
    monkeypatch: pytest.MonkeyPatch,
    selfhosted: bool,
    read_only: bool,
    personal_on: bool,
    refusal: str,
) -> None:
    store = SimpleNamespace(records=AsyncMock(return_value=[]), create=AsyncMock(return_value=True))
    monkeypatch.setattr(host_memory.HostMemory, "_store", AsyncMock(return_value=store))

    async def write(*, personal: bool) -> None:
        await _open(
            monkeypatch,
            mode="on",
            platform="web",
            parent="web:person",
            thread="web:thread",
            switch=True,
            selfhosted=selfhosted,
            personal=personal,
            read_only=read_only,
            personal_on=personal_on,
            write=True,
        )

    with pytest.raises(ToolError, match=refusal):
        await write(personal=False)
    store.create.assert_not_awaited()
    if read_only:
        with pytest.raises(ToolError, match=refusal):
            await write(personal=True)
    elif not personal_on:
        with pytest.raises(ToolError, match="Personal memory is off here"):
            await write(personal=True)
    else:
        await write(personal=True)
        store.create.assert_awaited_once()


async def test_a_held_web_chat_can_write_its_channel_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = SimpleNamespace(records=AsyncMock(return_value=[]), create=AsyncMock(return_value=True))

    async def channel_store(memory: host_memory.HostMemory) -> object:
        assert memory._kind == "channel"  # pyright: ignore[reportPrivateUsage]
        return store

    monkeypatch.setattr(host_memory.HostMemory, "_store", channel_store)
    place = await _open(
        monkeypatch,
        mode="on",
        platform="web",
        parent="web:visitor",
        thread="web:thread",
        hold=TurnHold("web", "web:visitor", client=True),
        write=True,
    )
    assert not place.read_only
    store.create.assert_awaited_once()


@pytest.mark.parametrize("destination", ["owner-dm", "room", "own-transcript"])
async def test_hosted_routine_memory_keeps_its_place_and_existing_restrictions(
    monkeypatch: pytest.MonkeyPatch, destination: str
) -> None:
    routine_id = uuid.uuid4()
    in_dm = destination == "owner-dm"
    in_room = destination == "room"
    row = SimpleNamespace(
        destination_kind="channel" if in_room else None,
        destination_id="room" if in_room else None,
        channel_id="room" if in_room else None,
    )
    monkeypatch.setattr(tools, "get_routine", AsyncMock(return_value=row))

    # The provider fire runs with built-ins enabled, and its credential names the fire.
    # A non-DM provider fire already stamps the whole turn read-only.
    async def open_memory(*, personal: bool) -> HostMemoryPlace:
        return await _open(
            monkeypatch,
            mode="off",
            thread=DM if in_dm else routine_scope_thread(routine_id),
            routine=True,
            read_only=not in_dm,
            personal=personal,
        )

    assert (await open_memory(personal=False)).read_only
    if in_room:
        with pytest.raises(ToolError, match="no personal memory"):
            await open_memory(personal=True)
    else:
        assert (await open_memory(personal=True)).read_only is not in_dm


async def test_a_daimon_records_self_hosted_turn_opens_daimons_own_memory_with_no_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Daimon record's self-hosted turn gets memory without a key, in Daimon's own store."""
    place = await _open(
        monkeypatch, mode="off", thread=ROOM, selfhosted=True, record="sh_agent_1", keyed=False
    )
    assert place.daimon_memory, "the agent's memory is Daimon's own store"
    resolve = cast("AsyncMock", getattr(tools, "resolve_features"))  # noqa: B009
    assert resolve.await_args is not None, "features were read"
    assert resolve.await_args.args[2].backend == "selfhosted", "features judged as self-hosted"


async def test_a_claude_records_self_hosted_turn_opens_its_anthropic_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One memory per agent: the record decides the store, never the reply's model."""
    place = await _open(monkeypatch, mode="off", thread=ROOM, selfhosted=True)
    assert not place.daimon_memory, "a Claude record keeps its Anthropic memory"
    with pytest.raises(ToolError, match="needs an Anthropic key"):
        await _open(monkeypatch, mode="off", thread=ROOM, selfhosted=True, keyed=False)


async def test_shadow_logs_the_turn_on_would_change_and_never_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with structlog.testing.capture_logs() as logs:
        await _open(monkeypatch, mode="shadow", thread=DM)
        await _open(monkeypatch, mode="shadow", thread=DM, switch=True)
        await _open(monkeypatch, mode="shadow", thread=ROOM)
    events = [entry for entry in logs if entry["event"] == "audience.shadow"]
    assert len(events) == 1, "only the turn that `on` would change"
    assert events[0]["kind"] == "memory_read_only" and events[0]["agent"] == "Agent"
    assert {"tenant_id", "channel_id", "reason"} <= events[0].keys()


async def test_mode_off_logs_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    with structlog.testing.capture_logs() as logs:
        await _open(monkeypatch, mode="off", thread=DM)
    assert not [entry for entry in logs if entry["event"] == "audience.shadow"]


def test_a_contained_room_uses_the_channel_store_only() -> None:
    """A held turn reaches its channel's store and no shared or personal one."""
    place = HostMemoryPlace(
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        agent_name="Agent",
        account_id=uuid.uuid4(),
        hold=TurnHold("discord", "channel", True),
        shared_thread=True,
        read_only=False,
    )
    kind = choose_store(place, personal=False, shared_on=True, personal_on=True, channel_on=True)
    assert kind == "channel"
    with pytest.raises(host_memory.HostMemoryError):
        choose_store(place, personal=True, shared_on=True, personal_on=True, channel_on=True)


@pytest.mark.parametrize(
    ("channel_id", "allowed"), [("channel", False), (None, True)], ids=["posts", "owner-only"]
)
async def test_a_provider_routine_fire_reads_personal_memory_only_where_claude_mounts_it(
    monkeypatch: pytest.MonkeyPatch, channel_id: str | None, allowed: bool
) -> None:
    """A fire whose result others see gets no personal store, as `headless_runner` mounts none."""
    routine_id = uuid.uuid4()
    row = SimpleNamespace(destination_kind=None, destination_id=None, channel_id=channel_id)
    monkeypatch.setattr(tools, "get_routine", AsyncMock(return_value=row), raising=False)
    thread = routine_scope_thread(routine_id)
    if allowed:
        place = await _open(monkeypatch, mode="off", thread=thread, personal=True)
        assert not place.routine_posts, "an owner-only routine keeps its personal memory"
        return
    with pytest.raises(ToolError, match="no personal memory"):
        await _open(monkeypatch, mode="off", thread=thread, personal=True)


@pytest.mark.parametrize("opened_with", [True, False], ids=["hub", "agent-key"])
async def test_an_agent_chat_reads_personal_memory_only_when_opened_with_it(
    monkeypatch: pytest.MonkeyPatch, opened_with: bool
) -> None:
    """As its Claude session mounts it: the caller's own store, read-only, only on request."""
    thread = agent_chat_scope(uuid.uuid4())
    if opened_with:
        place = await _open(
            monkeypatch,
            mode="off",
            thread=thread,
            personal=True,
            selfhosted=True,
            chat_personal=True,
            record="sh_agent_1",
        )
        assert place.read_only, "an agent chat turn has no built-ins to write with"
        assert place.account_id is not None, "the caller's own personal memory"
        return
    with pytest.raises(ToolError, match="without personal memory"):
        await _open(
            monkeypatch,
            mode="off",
            thread=thread,
            personal=True,
            selfhosted=True,
            chat_personal=False,
            record="sh_agent_1",
        )


async def test_a_workflow_step_can_not_create_edit_or_delete_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A step with read built-ins is offered the memory tools; the server makes them read-only."""
    place = await _open(
        monkeypatch, mode="off", thread=ROOM, selfhosted=True, record="sh_agent_1", step=True
    )
    assert place.read_only, "a step reads memory as a Claude step mounts it"
    memory = host_memory.HostMemory(cast("Any", None), cast("Any", _Session), place, "shared")
    for refused in (
        memory.create("a.md", "x"),
        memory.str_replace("a.md", "x", "y"),
        memory.delete("a.md"),
    ):
        with pytest.raises(host_memory.HostMemoryError, match="read-only"):
            await refused


@pytest.mark.parametrize(
    ("case", "personal_refusal"),
    [
        ("openai", "Personal memory is off here."),
        ("gemini", "Personal memory is off here."),
        ("selfhosted", "Personal memory is off here."),
        ("held", "Personal memory is not used in this channel."),
        ("shared", "A shared conversation has no personal memory."),
        ("agent-chat", "This conversation was started without personal memory."),
        ("personal-agent-chat", "Personal memory is off here."),
        ("workflow", "Personal memory is off here."),
        ("routine", "A routine that posts for others has no personal memory."),
        ("unattended", "Memory is off when nobody is in the conversation."),
    ],
)
async def test_workspace_memory_off_refuses_every_hosted_memory_tool(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    personal_refusal: str,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    for key in ("memory_shared", "memory_personal", "memory_channel"):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=key,
            value="off",
            locked=True,
            set_by=None,
            surface="cli",
        )
    await db_session.commit()

    selfhosted = case == "selfhosted"
    agent_chat = case.endswith("agent-chat")
    thread = ROOM
    if agent_chat:
        thread = agent_chat_scope(uuid.uuid4())
        chat = SimpleNamespace(account_id=account.id, personal_memory=case == "personal-agent-chat")
        monkeypatch.setattr(tools.conversations, "get", AsyncMock(return_value=chat))  # pyright: ignore[reportPrivateImportUsage]
    if case == "routine":
        thread = routine_scope_thread(uuid.uuid4())
        routine = SimpleNamespace(
            destination_kind="channel", destination_id="room", channel_id="room"
        )
        monkeypatch.setattr(tools, "get_routine", AsyncMock(return_value=routine))
    if case == "workflow":
        subject = SimpleNamespace(destination_kind=None, destination_id=None, channel_id=None)
        monkeypatch.setattr(
            tools,
            "bound_step",
            AsyncMock(return_value=SimpleNamespace(personal=True, subject=subject)),
        )
    # Both hosted providers use the same signed memory tool path and record kind.
    record = "sh_agent_test" if selfhosted else f"dm_agent_{case}"
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        chat_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=record),
        no_confirmation_surface=not selfhosted,
        anthropic_disabled=selfhosted,
        host_builtins=case == "routine",
        hold=TurnHold("discord", "channel", True) if case == "held" else None,
        requester_account_id=uuid.uuid4() if case == "shared" else None,
        **(
            {"workflow_run_id": uuid.uuid4(), "execution_id": uuid.uuid4()}
            if case == "workflow"
            else {"routine_id": uuid.uuid4(), "execution_id": uuid.uuid4()}
            if case == "routine"
            else {}
        ),
    )
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))

    def configured(_client: object) -> bool:
        return True

    monkeypatch.setattr(tools, "anthropic_configured", configured)
    origin = _origin(
        tenant.id,
        account.id,
        thread,
        read_only=False,
        record=record,
        attended=not agent_chat and case not in {"routine", "workflow", "unattended"},
    )
    monkeypatch.setattr(tools, "require_turn_origin", AsyncMock(return_value=origin))
    store = AsyncMock(side_effect=AssertionError("memory is off"))
    monkeypatch.setattr(host_memory.HostMemory, "_store", store)
    runtime = cast(
        "McpRuntime",
        SimpleNamespace(client=object(), settings=None, session_factory=db_session_factory),
    )
    mcp = FastMCP()
    tools.register_agent_memory_tools(mcp, runtime)
    shared_refusal = {
        "held": "Memory is off in this channel.",
        "unattended": "Memory is off when nobody is in the conversation.",
    }.get(case, "Memory is off here.")
    tool_args: dict[str, dict[str, str]] = {
        "memory_view": {},
        "memory_create": {"content": "note"},
        "memory_str_replace": {"old_str": "old", "new_str": "new"},
        "memory_delete": {},
    }
    async with Client(mcp) as client:
        for tool, args in tool_args.items():
            for personal, refusal in ((False, shared_refusal), (True, personal_refusal)):
                with pytest.raises(ToolError) as error:
                    await client.call_tool(
                        tool,
                        {
                            "origin_context_id": "origin",
                            "personal": personal,
                            "path": "/note",
                            **args,
                        },
                    )
                assert str(error.value) == refusal
    store.assert_not_awaited()


async def test_selfhosted_memory_tool_settings_lock_returns_clean_error_without_a_row(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> None:
    from daimon.core.memory_store import selfhosted_store
    from daimon.core.stores.selfhosted_memory import SHARED_SCOPE

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="sh_agent_test")
    auth = auth_identity(account.id, tenant.id, role=Role.USER, platform="discord",
                         chat_agent_id=agent_id, anthropic_disabled=True)  # fmt: skip
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    monkeypatch.setattr(
        tools,
        "require_turn_origin",
        AsyncMock(
            return_value=_origin(
                tenant.id, account.id, ROOM, read_only=False, record="sh_agent_test"
            )
        ),
    )
    settings = bare_settings()
    settings.features["memory_shared"] = "off:locked"
    env_features.cache_clear()
    request.addfinalizer(env_features.cache_clear)
    runtime = cast(
        "McpRuntime",
        SimpleNamespace(client=object(), settings=settings, session_factory=db_session_factory),
    )
    mcp = FastMCP()
    tools.register_agent_memory_tools(mcp, runtime)
    async with Client(mcp) as client:
        with pytest.raises(ToolError, match="Memory is off here"):
            await client.call_tool(
                "memory_create",
                {"origin_context_id": "origin", "path": "/note.md", "content": "note"},
            )
    assert (
        await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=agent_id, scope=SHARED_SCOPE
        )
        is None
    )


async def test_selfhosted_memory_tool_uses_runtime_settings_over_environment_lock(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> None:
    from daimon.core.memory_store import selfhosted_store
    from daimon.core.stores.selfhosted_memory import SHARED_SCOPE

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="sh_agent_test")
    auth = auth_identity(account.id, tenant.id, role=Role.USER, platform="discord",
                         chat_agent_id=agent_id, anthropic_disabled=True)  # fmt: skip
    monkeypatch.setattr(tools, "_auth", AsyncMock(return_value=auth))
    monkeypatch.setattr(
        tools,
        "require_turn_origin",
        AsyncMock(
            return_value=_origin(
                tenant.id, account.id, ROOM, read_only=False, record="sh_agent_test"
            )
        ),
    )
    settings = bare_settings()
    settings.features["memory_shared"] = "on"
    monkeypatch.setenv("DAIMON_FEATURES__MEMORY_SHARED", "off:locked")
    env_features.cache_clear()
    request.addfinalizer(env_features.cache_clear)
    runtime = cast(
        "McpRuntime",
        SimpleNamespace(client=object(), settings=settings, session_factory=db_session_factory),
    )
    mcp = FastMCP()
    tools.register_agent_memory_tools(mcp, runtime)
    async with Client(mcp) as client:
        result = await client.call_tool(
            "memory_create",
            {"origin_context_id": "origin", "path": "/note.md", "content": "note"},
        )
    assert isinstance(result.content[0], TextContent)
    assert result.content[0].text == "Saved /note.md."
    assert (
        await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=agent_id, scope=SHARED_SCOPE
        )
        is not None
    )
