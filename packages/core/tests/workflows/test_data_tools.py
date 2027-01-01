"""Publishing a workflow that uses a company data server: what a step may name, and what is
refused before it could only fail at run time."""

from __future__ import annotations

from dataclasses import replace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from daimon.core.authz import Subject
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import McpIdentitySettings, Settings
from daimon.core.connections import declared, review
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.stores import agent_tool_rules, connection_moves, connections, workflows
from daimon.core.stores.accounts import get_account
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows import service
from daimon.core.workflows.access import Who
from daimon.core.workflows.service import Env
from daimon.core.workflows.validate import Validation
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.workflows import NOW, World, make_world
from mux.contracts.config import BackendConfig
from mux.contracts.ids import Provider
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

_GUILD = "400"
_ROOM = "111"
_SCOPE = {"tool": "records/move_item", "where": {"board": {"in": ["plan"]}}}
_TOOLS = [
    ["get_item", "read"],
    # Declared kinds decide, whatever the names say.
    ["fetch_and_store", "read"],
    ["list_and_close", "write"],
    ["move_item", "write"],
    ["pay", "needs_a_person"],
]


def _with_data(settings: Settings) -> Settings:
    declared = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://host.example/mcp"},
            "mcp_identity": {
                "servers": [
                    {
                        "name": "records",
                        "url": "https://records.example/mcp",
                        "issuer": "example",
                        "audience": "records",
                        "agents": ["reader"],
                        "workspaces": [f"discord:{_GUILD}"],
                        "channel_scoped": False,
                        "door": {"tools": _TOOLS},
                    }
                ]
            },
        }
    )
    return settings.model_copy(update={"mcp": declared.mcp, "mcp_identity": declared.mcp_identity})


#: The same read in an Action, called with the workflow's own agent.
_READ: dict[str, Any] = {"kind": "action", "tool": "records/get_item", "next": "f"}


def _agent(**fields: Any) -> dict[str, Any]:
    step = {"kind": "agent", "agent": "reader", "instructions": "x", "at": _ROOM, "next": "f"}
    return {k: v for k, v in (step | fields).items() if v is not None}


async def _world(
    db: AsyncSession,
    step: dict[str, Any],
    *,
    platform: Any = "discord",
    home: str | None = None,
    **fields: Any,
) -> tuple[World, Env]:
    world = await make_world(
        db,
        {"a": step, "f": {"kind": "finish"}},
        "a",
        platform=platform,
        home=home,
        workspace_id=_GUILD,
        spec_fields={"defaults": {"agent": "reader"}, **fields},
    )
    tenant = await get_tenant(db, world.tenant_id)
    assert tenant is not None, "the workflow's workspace exists"
    await make_platform_principal(
        db, tenant=tenant, account=await get_account(db, world.owner), platform=platform,
        external_id="U-owner",
    )  # fmt: skip
    await db.commit()

    async def agents() -> list[Any]:
        return [ma_agent(id="agent_reader", name="reader", tenant_id=world.tenant_id)]

    who = Who(world.tenant_id, world.owner, admin=True)
    env = Env(world.sm, _with_data(world.settings), who, NOW, agents)
    await _connect(env)
    return world, env


async def _connect(env: Env, **levels: Any) -> ConnectionRow | None:
    """The data server as the connection it is in this workspace, which the publisher reaches.
    Its reads have full access and the rest asks first, but for `levels`."""
    tenant_id = env.who.tenant_id
    await declared.refresh(env.sm, env.settings.mcp_identity)
    async with env.sm.begin() as db:
        found = await connections.list_connections(db, tenant_id=tenant_id)
        if not found:
            return None
        listed = [
            {"name": name, "inputSchema": {}, "annotations": {"readOnlyHint": kind == "read"}}
            for name, kind in _TOOLS
        ]
        await review.note_listing(db, found[0], listed)
        for name, kind in _TOOLS:
            await connections.set_level(
                db, tenant_id=tenant_id, connection_id=found[0].id, name=name,
                level=levels.get(name, "full" if kind == "read" else "ask"),
            )  # fmt: skip
        await db.execute(text("UPDATE connections SET added_by = :me"), {"me": env.who.account_id})
    return found[0]


async def _validated(env: Env, world: World) -> Validation:
    draft = await service.get_draft(env, world.workflow_id)
    return await service.validate(env, world.workflow_id, draft.spec)


def _codes(result: Validation) -> list[str]:
    return [p.message for p in result.errors if p.code in ("data_tool", "unknown_tool")]


@pytest.mark.parametrize(
    "step",
    [
        _agent(tools=["records/get_item", "records/fetch_and_store"]),
        _agent(tools=["records/get_item", "records/move_item"], writes_to=[_SCOPE]),
        _agent(tools=["records/get_item"], at=None),
        _agent(tools=["records/move_item"], writes="allow", at=None),
        _agent(tools=["records/move_item"], writes={"records/move_item": "allow"}),
        _agent(tools=["records/move_item"], writes="allow", writes_to=[_SCOPE]),
        _agent(tools=["records/move_item"], other_tools="ask"),
        _READ,
    ],
    ids=["reads", "scoped", "no place", "allowed", "allowed by name", "limited", "asks", "action"],
)
async def test_a_step_may_name_the_data_tools_it_may_use(
    db_session: AsyncSession, step: dict[str, Any]
) -> None:
    world, env = await _world(db_session, step)
    result = await _validated(env, world)
    assert _codes(result) == [], f"nothing about its data tools is refused: {result.errors}"


_GET = "Get item uses company data"
_CHANGE = {"tools": ["records/move_item"], "writes_to": [_SCOPE]}


@pytest.mark.parametrize(
    ("step", "message"),
    [
        pytest.param(
            _agent(tools=["records/move_item"]),
            "Move item changes company data, so allow it for this step",
            id="write not allowed",
        ),
        pytest.param(
            _agent(tools=["records/move_item"], writes="propose", review=["owner"]),
            "Move item changes company data, so allow it for this step",
            id="write to propose",
        ),
        pytest.param(
            _agent(tools=["records/list_and_close"]),
            "List and close changes company data, so allow it for this step",
            id="write by its declared kind",
        ),
        pytest.param(
            _agent(writes_to=[_SCOPE]),
            "Move item uses company data, so list each tool this step may use",
            id="no tools list",
        ),
        pytest.param(
            _agent(tools=["records/pay"]),
            "A workflow can't use Pay: it needs a person or is turned off here",
            id="needs a person",
        ),
        pytest.param(
            {**_READ, "tool": "records/move_item"},
            "Move item changes company data, so only an agent step can use it",
            id="action that writes",
        ),
        pytest.param(
            {**_READ, "tool": "records/pay"},
            "A workflow can't use Pay: it needs a person or is turned off here",
            id="action that needs a person",
        ),
    ],
)
async def test_publishing_refuses_a_data_tool_that_could_not_run(
    db_session: AsyncSession, step: dict[str, Any], message: str
) -> None:
    world, env = await _world(db_session, step)
    assert _codes(await _validated(env, world)) == [message], "one plain reason"
    with pytest.raises(service.Invalid):
        await service.publish(env, world.workflow_id, "")


@pytest.mark.parametrize("made", ["agent", "for each", "action"])
@pytest.mark.parametrize(
    ("seen_by", "tools", "warned"),
    [
        ("owner", ["records/get_item"], False),
        ("shared", ["records/get_item"], True),
        ("given access", ["records/get_item"], True),
        ("shared", [], False),
        ("given access", [], True),
    ],
)
async def test_publishing_warns_once_who_sees_company_data_and_who_uses_your_access(
    db_session: AsyncSession, seen_by: str, tools: list[str], warned: bool, made: str
) -> None:
    step = _agent(tools=tools)
    if made == "action":
        step = _READ if tools else {"kind": "finish"}
    if made == "for each":
        do = {k: v for k, v in step.items() if k != "next"}
        step = {"kind": "for_each", "items": "${{ [1] }}", "do": do, "next": "f"}
    world, env = await _world(db_session, step)
    if seen_by != "owner":
        await service.patch(env, world.workflow_id, service.Patch(visibility="shared"))
    if seen_by == "given access":
        tenant = await get_tenant(db_session, world.tenant_id)
        assert tenant is not None, "the workflow's workspace exists"
        editor = await make_account(db_session, tenant=tenant)
        await db_session.commit()
        await service.patch(env, world.workflow_id, service.Patch(editors=[str(editor.id)]))
        by_editor = replace(env, who=Who(world.tenant_id, editor.id))
        spec = (await service.get_draft(env, world.workflow_id)).spec
        spec["triggers"] = [{"id": "go", "kind": "manual"}]  # a change that makes it theirs
        said = await service.validate(by_editor, world.workflow_id, spec)
        said = [p.message for p in said.warnings if "uses your access" in p.message]
        assert len(said) == 1, f"its owner can run what they publish: {said}"
    found = (await _validated(env, world)).warnings
    shown = [p.message for p in found if p.code in ("data_shown", "runs_as_you")]
    assert len(shown) == warned, f"{seen_by}: {found}"
    uses = [m for m in shown if "anyone who can run it uses your access" in m.lower()]
    assert len(uses) == (seen_by == "given access"), f"{seen_by}: {shown}"


async def test_an_action_reads_company_data_with_the_workflows_own_agent(
    db_session: AsyncSession,
) -> None:
    """A version keeps the tools and rules of the agents it names, and each read is checked by
    them, so the workspace's default agent does not do."""
    world, env = await _world(db_session, _READ, defaults=None)
    errors = [p.message for p in (await _validated(env, world)).errors]
    assert errors == ["Set defaults.agent, the agent that Get item is used with"], "it says why"


async def test_a_poll_cannot_call_a_data_tool(db_session: AsyncSession) -> None:
    poll = {
        "id": "p",
        "kind": "poll",
        "agent": "reader",
        "tool": "records/get_item",
        "every": "1h",
        "items": "result.items",
        "key": "item.id",
    }
    world, env = await _world(db_session, _agent(), triggers=[poll])
    message = "A poll can't use Get item, which works on company data"
    assert _codes(await _validated(env, world)) == [message], "a poll has no room to work in"


@pytest.mark.parametrize("made", ["agent", "action"])
async def test_data_tools_work_only_on_discord(db_session: AsyncSession, made: str) -> None:
    step = _READ if made == "action" else _agent(tools=["records/get_item"], at="C111")
    world, env = await _world(db_session, step, platform="slack")
    found = _codes(await _validated(env, world))
    assert f"{_GET}, which workflows can't use in this chat app" in found, f"it says why: {found}"


async def _runs_on(db: AsyncSession, world: World, provider: Provider, profile: str) -> None:
    model = "gemini-3.8-flash" if provider == "gemini" else "gpt-6-luna"
    backend = BackendConfig(backend=provider, profile=profile, model=model)
    await set_channel_backend(db, channel_ref(world.tenant_id, "discord", _ROOM), backend)
    await db.commit()


@pytest.mark.parametrize(
    ("provider", "profile", "builtins"),
    [("openai", "openai.persistent_workspace", "all"), ("gemini", "gemini.inline_reuse", None)],
)
async def test_a_step_on_another_provider_publishes_with_data_tools(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    provider: Provider,
    profile: str,
    builtins: str | None,
) -> None:
    monkeypatch.setenv(DEFAULT_KEY_ENV[provider], "test")
    step = _agent(tools=["records/get_item"], at="home", builtins=builtins)
    world, env = await _world(db_session, step, home=_ROOM)
    # An agent made on that provider: Daimon keeps its record.
    agent = ma_agent(id="dm_agent_reader", name="reader", tenant_id=world.tenant_id)
    model = agent.model.model_copy(update={"provider": provider})
    agents = AsyncMock(return_value=[agent.model_copy(update={"model": model})])
    await _runs_on(db_session, world, provider, profile)
    await service.publish(replace(env, agents=agents), world.workflow_id, "")


@pytest.mark.parametrize("made", ["agent", "action"])
async def test_data_tools_refuse_a_self_hosted_step(db_session: AsyncSession, made: str) -> None:
    step = _READ if made == "action" else _agent(tools=["records/get_item"], at="home")
    world, env = await _world(db_session, step, home=_ROOM)
    await _runs_on(db_session, world, "selfhosted", "selfhosted.loop")
    with pytest.raises(service.Invalid, match="company data, which self-hosted agents can't"):
        await service.publish(env, world.workflow_id, "")


@pytest.mark.parametrize("made", ["agent", "action"])
async def test_an_agent_rule_that_asks_rules_out_a_data_tool(
    db_session: AsyncSession, made: str
) -> None:
    step = _READ if made == "action" else _agent(tools=["records/get_item"])
    world, env = await _world(db_session, step)
    env.settings.tool_safety = env.settings.tool_safety.model_copy(update={"agent_rules": True})
    conn = await _connect(env)
    assert conn is not None, "the workspace has the data server"
    await agent_tool_rules.set_rule(
        db_session,
        tenant_id=world.tenant_id,
        agent_id="agent_reader",
        agent_name="reader",
        tool_key="records/get_item",
        server_url=conn.url,
        rule="ask",
        set_by="U1",
        actor=Subject(platform_user_id="U1", is_admin=True),
    )
    await db_session.commit()
    message = "Get item asks a person first here, so a workflow can't use it. Ask an admin"
    assert _codes(await _validated(env, world)) == [message], "a data read can't stop to ask"


async def test_a_level_that_asks_rules_out_a_read_but_no_scoped_change(
    db_session: AsyncSession,
) -> None:
    """The scope the admin approved lets a change out that asks first. Nothing lets out a read."""
    both = {**_CHANGE, "tools": ["records/get_item", "records/move_item"]}
    world, env = await _world(db_session, _agent(**both))
    await _connect(env, get_item="ask", move_item="ask")
    message = "Get item asks a person first here, so a workflow can't use it. Ask an admin"
    assert _codes(await _validated(env, world)) == [message], "only the read"


async def test_an_older_name_of_the_data_server_is_held_to_the_same_rules(
    db_session: AsyncSession,
) -> None:
    step = _agent(tools=["old/get_item", "old/move_item"])
    world, env = await _world(db_session, step)
    conn = await _connect(env)
    assert conn is not None, "the workspace has the data server"
    async with world.sm.begin() as db:
        await connection_moves.save(
            db,
            connection_moves.MoveRow(
                tenant_id=world.tenant_id, agent_id="agent_reader", name="old",
                agent_name="reader", url=conn.url, entry=None, safety={},
                connection_id=conn.id, own_connection_id=None, moved_at=NOW,
            ),
        )  # fmt: skip
    message = "Move item changes company data, so allow it for this step"
    assert _codes(await _validated(env, world)) == [message], "the read passes"


async def test_a_version_keeps_the_data_tools_it_was_published_with(
    db_session: AsyncSession,
) -> None:
    world, env = await _world(db_session, _agent(tools=["records/get_item"]))
    await service.publish(env, world.workflow_id, "")
    version = await workflows.get_version(
        db_session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=2
    )
    assert version is not None, "it published"
    kept = (version.agent_tools or {})["reader"]
    assert "records/get_item" in kept, "its runs are held to what this publish saw"

    # The operator takes the tool out of the declaration.
    (door,) = env.settings.mcp_identity.doors
    server = door.model_dump()
    server["door"]["tools"] = [each for each in _TOOLS if each[0] != "get_item"]
    identity = McpIdentitySettings.model_validate({"servers": [server]})
    later = replace(env, settings=env.settings.model_copy(update={"mcp_identity": identity}))
    assert _codes(await _validated(later, world)) == ["reader cannot call records/get_item"]
    started = await service.start(later, world.workflow_id, {})
    assert started.status in ("queued", "running"), "what is published goes on"


async def test_who_published_is_kept_by_what_the_server_declares(
    db_session: AsyncSession,
) -> None:
    """An editor moves the schedule. The waiver covers the step because its tool is a read,
    though it is named like a write."""
    daily = {"id": "daily", "kind": "schedule", "cron": "0 9 * * *"}
    step = _agent(tools=["records/fetch_and_store"])
    world, env = await _world(db_session, step, triggers=[daily], untrusted_waiver="Our own items")
    await service.publish(env, world.workflow_id, "")
    tenant = await get_tenant(db_session, world.tenant_id)
    assert tenant is not None, "the workflow's workspace exists"
    other = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, tenant=tenant, account=other, platform="discord", external_id="U-editor"
    )
    await db_session.commit()
    editor = replace(env, who=Who(world.tenant_id, other.id, admin=True))
    draft = await service.get_draft(editor, world.workflow_id)
    spec = draft.spec | {"triggers": [daily | {"cron": "0 7 * * *"}]}
    await service.save_draft(editor, world.workflow_id, base_revision=draft.revision, spec=spec)
    number = (await service.publish(editor, world.workflow_id, "")).live_version
    assert number is not None, "it published"
    version = await workflows.get_version(
        db_session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=number
    )
    assert version is not None and version.published_by_account_id == other.id
    assert version.maker_account_id == world.owner, "it still runs as who published the step"
