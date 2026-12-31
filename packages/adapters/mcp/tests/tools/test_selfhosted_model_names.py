"""A self-hosted model is named like any other: every tool that takes a model knows it."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.agents import register_agent_tools
from daimon.adapters.mcp.tools.helpers import register_helper_tools
from daimon.adapters.mcp.tools.models import register_model_tools
from daimon.adapters.mcp.tools.thread_model import register_thread_model_tools
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.stores import agent_backends
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import mark_serving_helpers
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.factories import make_account
from daimon.testing.ma_models import ma_agent
from daimon.testing.pytest_plugin import db_preflight as db_preflight
from daimon.testing.selfhosted_offer import offer_hosted_models
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import Middleware

from packages.adapters.mcp.tests.tools.test_member_fork_switch import fresh_chat as fresh_chat

pytestmark = [
    pytest.mark.usefixtures("provider_keys"),
    # An admin: who may do it is each tool's own test.
    pytest.mark.parametrize("fresh_chat", ["admin"], indirect=True),
]

FLASH = "openrouter/deepseek/deepseek-v4.1-flash-1214"
#: What the gateway offers here. The first is the default, so a tool that lost the name shows.
OFFERED = {
    "openrouter/aion-labs/aion-3.5": "AionLabs: Aion 3.5",
    FLASH: "DeepSeek: DeepSeek V4.1 Flash 1214",
    "openrouter/deepseek/deepseek-v4.1": "DeepSeek: DeepSeek V4.1",
    # Its id is also a built-in model's.
    "gpt-6-luna": "GPT-6 Luna, ours",
}
#: The ways a person or `list_models` names it.
NAMES = (FLASH, OFFERED[FLASH], "deepseek v4.1 flash")

#: Every tool of the server, as `test_tool_schema_snapshot.py` records it.
RECORDED = Path(__file__).parents[1] / "__snapshots__" / "test_tool_schema_snapshot"

#: Each tool that takes a `model`, what else it is told, and whether it is a chat turn's.
TOOLS: dict[str, tuple[dict[str, Any], bool]] = {
    "ask_helper": (
        {"helper": "new", "message": "What do you think?", "title": "Opinion", "wait": False},
        True,
    ),
    "create_agent": ({"name": "Scribe"}, True),
    "fork_agent": (
        {"source_name": "Daimon", "new_name": "Copy", "expected_ma_agent_id": "agent_daimon"},
        True,
    ),
    "request_agent_backend_switch": (
        {"agent_name": "Daimon", "target_backend": "selfhosted", "for_everyone": True},
        True,
    ),
    "request_channel_pin": ({}, True),
    "set_agent_backend": ({"name": "Daimon", "backend": "selfhosted", "preview_only": True}, False),
    "set_thread_model": ({}, True),
    "update_agent": ({"name": "Writer", "expected_ma_agent_id": "agent_writer"}, False),
}


class _As(Middleware):
    """Every call is this person's."""

    def __init__(self, auth: object) -> None:
        self._auth = auth

    async def on_message(self, context: Any, call_next: Any) -> Any:
        if context.fastmcp_context is not None:
            await context.fastmcp_context.set_state("auth", self._auth, serializable=False)
        return await call_next(context)


def _server(runtime: McpRuntime, auth: object) -> FastMCP:
    mcp = FastMCP("models", middleware=[_As(auth)])
    register_agent_tools(mcp, runtime)
    register_helper_tools(mcp, runtime)
    register_model_tools(mcp, runtime)
    register_thread_model_tools(mcp, runtime)
    return mcp


@pytest.fixture
async def chat(fresh_chat):
    auth = fresh_chat.auth
    made_by = {"daimon_account": str(auth.account_id)}
    writer = ma_agent(id="agent_writer", tenant_id=auth.tenant_id, name="Writer", metadata=made_by)
    fresh_chat.ma.add(writer)
    async with fresh_chat.runtime.session_factory.begin() as session:
        await offer_hosted_models(session, auth.tenant_id, dict.fromkeys(OFFERED), names=OFFERED)
        await mark_serving_helpers(session, origin_id=fresh_chat.origin.id, folder_token="f")
    return replace(fresh_chat, auth=replace(auth, is_platform_admin=True))


async def _call(chat, tool: str, **said: object) -> str:
    """What the tool answers, or its refusal."""
    given, in_chat = TOOLS[tool]
    auth = chat.auth if in_chat else replace(chat.auth, chat_agent_id=None, chat_session_id=None)
    context = {"origin_context_id": str(chat.origin.id)} if in_chat else {}
    async with Client(_server(chat.runtime, auth)) as client:
        try:
            done = await client.call_tool(tool, {**given, **context, **said})
        except ToolError as refused:
            return str(refused)
    return json.dumps(done.structured_content)


async def _setting(chat, ma_agent_id: str):
    async with chat.runtime.session_factory() as session:
        return await agent_backends.current(
            session,
            chat.auth.tenant_id,
            derive_agent_uuid(tenant_id=chat.auth.tenant_id, ma_agent_id=ma_agent_id),
        )


async def test_every_tool_that_takes_a_model_is_in_the_table(chat) -> None:
    async with Client(_server(chat.runtime, chat.auth)) as client:
        served = {tool.name for tool in await client.list_tools()}
    taking: set[str] = set()
    for path in RECORDED.glob("*.json"):
        recorded = json.loads(path.read_text())
        if isinstance(recorded, dict) and "model" in recorded["parameters"].get("properties", {}):
            taking.add(path.stem.partition("[")[2].removesuffix("]"))
    assert taking == set(TOOLS), "a tool that takes a model must know a self-hosted one"
    assert taking <= served


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize("tool", TOOLS)
async def test_a_tool_knows_a_self_hosted_model_by_id_and_by_name(chat, tool, name) -> None:
    answer = await _call(chat, tool, model=name)

    # update_agent's answer doesn't name the model, so its agent's setting does.
    updated = await _setting(chat, "agent_writer") if tool == "update_agent" else None
    known = answer if updated is None else str(updated.model)
    assert "DeepSeek V4.1 Flash" in known or FLASH in known, answer
    for unknown in ("isn't available", "not available", "isn't a known", "isn't a model"):
        assert unknown not in answer, answer


async def test_an_agent_created_on_a_self_hosted_model_by_name_runs_on_it(chat) -> None:
    answer = await _call(chat, "create_agent", model="deepseek v4.1 flash")

    assert "Scribe runs on DeepSeek V4.1 Flash" in answer, answer
    setting = await _setting(chat, "agent_copy_1")
    assert setting is not None and (setting.backend, setting.model) == ("selfhosted", FLASH)


@pytest.fixture
async def keyless(chat):
    """The same chat on an install with no Claude key: agents are Daimon's own records."""
    tenant_id = chat.auth.tenant_id
    async with chat.runtime.session_factory.begin() as session:
        # The workspace's own account, as provisioning makes it: it holds the records.
        tenant = await get_tenant(session, tenant_id)
        await make_account(session, tenant=tenant, id=derive_guild_account_uuid(tenant_id))
    refuse = httpx.MockTransport(lambda request: pytest.fail(f"reached {request.url}"))
    async with AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        http_client=httpx.AsyncClient(transport=refuse),
    ) as client:
        yield replace(chat, runtime=replace(chat.runtime, client=client))


@pytest.mark.parametrize(
    ("said", "made_on"),
    [
        ("deepseek v4.1 flash", ("selfhosted", FLASH)),
        ("GPT-6 Luna, ours", ("selfhosted", "gpt-6-luna")),
        ("luna", ("openai", "gpt-6-luna")),
    ],
)
async def test_without_a_claude_key_it_is_made_on_the_model_named(keyless, said, made_on) -> None:
    made = json.loads(await _call(keyless, "create_agent", model=said))

    assert (made["provider"], made["active_model"]) == made_on


async def test_without_a_claude_key_a_provider_that_is_off_is_refused(keyless, monkeypatch) -> None:
    monkeypatch.delenv(DEFAULT_KEY_ENV["openai"])
    answer = await _call(keyless, "create_agent", model="astra")

    assert answer == "OpenAI isn't turned on here. Nothing was created."


@pytest.mark.parametrize("tool", TOOLS)
async def test_a_name_several_self_hosted_models_share_asks_which(chat, tool) -> None:
    answer = await _call(chat, tool, model="deepseek")

    assert "could mean" in answer, answer
    assert OFFERED[FLASH] in answer and "Aion" not in answer, "only those it could mean"
    assert chat.ma.created == [], "nothing is created on a guess"


async def test_an_unknown_name_points_at_the_list(chat) -> None:
    answer = await _call(chat, "create_agent", model="aion 3.3")

    assert "list_models" in answer and "runs on" not in answer, answer


async def test_a_copy_of_a_self_hosted_agent_may_name_its_model(chat) -> None:
    await _call(chat, "set_agent_backend", model="deepseek v4.1 flash", preview_only=False)
    answer = await _call(chat, "fork_agent", model="deepseek v4.1 flash")

    copy = await _setting(chat, "agent_copy_1")
    assert copy is not None and (copy.backend, copy.model) == ("selfhosted", FLASH), answer


async def test_a_short_name_a_built_in_model_has_stays_its(chat) -> None:
    answer = await _call(chat, "create_agent", model="flash")

    assert "Gemini 3.8 Flash" in answer, answer


async def test_list_models_narrows_to_what_was_asked(chat) -> None:
    async with Client(_server(chat.runtime, chat.auth)) as client:
        found = await client.call_tool("list_models", {"query": "deepseek flash", "limit": 5})
        one = await client.call_tool("list_models", {"limit": 1})

    assert [row["id"] for row in found.structured_content["models"]] == [FLASH]
    assert found.structured_content["more"] == 0
    assert len(one.structured_content["models"]) == 1, "the limit is the caller's"
