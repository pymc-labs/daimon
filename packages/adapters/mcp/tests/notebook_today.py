"""What the notebook family's calls do today, recorded the same way before and after the
family moved to the owner's rule.

`record_today` takes each call on every path through an in-process MCP client, behind the
real gate, and keeps what can be compared across runs: the result as the client receives
it (every value kept but what differs on each run: ids, links' tokens, times), the card
stored and posted, the tools reached, a Managed Agents session's pause list
and tools hash, and the tools' schemas. `notebook_baseline.BASELINE` is its output at the
commit before the move; `test_feature_off_is_todays_behaviour` compares the code now,
feature off, with it. This module only uses what both commits have, so it records both.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import uuid
from collections.abc import Mapping
from urllib.parse import urlsplit

from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.middleware.host_call_gate import HostCallGate
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.agent_edits import register_agent_edit_tools
from daimon.adapters.mcp.tools.notebook import register_notebook_tools
from daimon.adapters.mcp.tools.publish import register_publish_tools
from daimon.core.config import NotebookSettings, Settings
from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE
from daimon.core.features.model_input import TOOLSET_KEYS, SessionToolset
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.posted_controls import PostedCard
from daimon.core.scope import DeploymentDefault
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    SessionAsks,
    ToolSafetyPolicy,
    chat_session_tools,
    has_confirmation_gate,
)
from fastmcp import Client, FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from mcp.types import CallToolRequestParams, TextContent
from pydantic import HttpUrl, JsonValue, SecretStr, TypeAdapter, ValidationError
from sqlalchemy import text

from .test_host_call_gate import (
    _CHANNEL,
    _MA_AGENT,
    _THREAD,
    _URL,
    Rig,
    _cards,
    _origin_id,
    _settings,
)
from .test_stored_card_every_provider import _as, _origin

NOTEBOOK_TOOL = "create_notebook_upload_url"
ATTACHMENT_TOOL = "create_attachment_upload_url"
NOTEBOOK: dict[str, JsonValue] = {"slug": "q3-forecast"}
ATTACHMENT: dict[str, JsonValue] = {"slug": "q3-forecast", "name": "posterior.nc"}
REPORT: dict[str, JsonValue] = {
    "what": "report",
    "slug": "q3",
    "title": "Q3",
    "recipients": [{"name": "Ana", "label": "ana"}],
    "cap_usd": 1.0,
}
#: The four calls the notebook family's owner's rule decides, by the card they ask with.
ENTRIES: dict[str, tuple[str, dict[str, JsonValue]]] = {
    "notebook": (NOTEBOOK_TOOL, NOTEBOOK),
    "attachment": (ATTACHMENT_TOOL, ATTACHMENT),
    "publish_notebook": ("publish", {"what": "notebook", **NOTEBOOK}),
    "publish_attachment": ("publish", {"what": "attachment", **ATTACHMENT}),
}
#: Gated calls off the owner's rule, by the paths they are asked on: only where asking, or
#: a refusal, runs nothing outside the test.
OFF_THE_RULE: dict[str, tuple[str, ...]] = {
    "publish_report": ("managed agents chat", "openai"),
    "revert_agent": ("openai",),
}
_TOOLS = (NOTEBOOK_TOOL, ATTACHMENT_TOOL, "publish", "revert_agent")
_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_JSON: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
#: A slug as the notebook host is given it: its owner's 12-character tag (13 where an "x"
#: keeps it from starting with a dash, `notebooks.publish`), then the slug asked for.
_OWNED_SLUG = re.compile(r"(?:x-[\w-]{11}|\w[\w-]{11})-(\S+)")


def notebook_settings(**features: str) -> Settings:
    """The gate tests' settings, with the notebook host set up so the tools register."""
    host = NotebookSettings(host_url=HttpUrl("http://nb:8001"), admin_secret=SecretStr("s"))
    return _settings(**features).model_copy(update={"notebook": host})


def notebook_runtime(
    rig: Rig,
    settings: Settings,
    client: AsyncAnthropic | None = None,
    *,
    table: Mapping[str, Described] = TABLE,
) -> McpRuntime:
    """The tools' runtime, with the gate attached as the server attaches it, deciding
    from `table`."""
    runtime = McpRuntime(
        session_factory=rig.sessions,
        client=client or AsyncAnthropic(api_key="test-key"),
        settings=settings,
        deployment_default=DeploymentDefault(),
    )
    gate = HostCallGate(runtime, public_url=_URL, table=table)
    rig.middleware.attach_host_call_gate(gate)
    return runtime


class _Reached(Middleware):
    """Inside the gate, as the tools see a call: seeds the caller as the identity edge does
    and records each call that reaches a tool in `rig.ran`."""

    def __init__(self, rig: Rig, identity: AuthIdentity) -> None:
        self._rig = rig
        self._identity = identity

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        message = context.message
        if isinstance(message, CallToolRequestParams) and message.name != "call_tool":
            if context.fastmcp_context is not None:
                await context.fastmcp_context.set_state("auth", self._identity, serializable=False)
            args = dict(message.arguments or {})
            self._rig.ran.append((message.name, args, host_confirmed_call.get()))
        return await call_next(context)


def serve(rig: Rig, runtime: McpRuntime, identity: AuthIdentity) -> FastMCP:
    """The rig's server, dispatching as `identity` behind the production search proxy,
    serving the real notebook, `publish` and agent edit tools."""
    rig.production_search = True
    server = rig.server(identity)
    register_notebook_tools(server, runtime)
    register_publish_tools(server, runtime)
    register_agent_edit_tools(server, runtime)
    server.add_middleware(_Reached(rig, identity))
    return server


def plain(value: str) -> str:
    """`value` without what differs between runs: ids."""
    return _ID.sub("<id>", value)


def _stable(value: str) -> str:
    """A string without what differs on every run, normalised by its shape: a URL keeps
    its scheme and host (its path carries a token), a timestamp is only a timestamp, a
    notebook's slug keeps the slug asked for but not its owner's tag (made from the run's
    own ids), and ids are `<id>`. Any other string is kept, so a wrong slug or an empty
    link differs."""
    if owned := _OWNED_SLUG.fullmatch(value):
        return f"<owner>-{owned[1]}"
    found = urlsplit(value)
    if found.scheme in ("http", "https") and found.netloc:
        return f"<url {found.scheme}://{found.netloc}>"
    try:
        dt.datetime.fromisoformat(value)
    except ValueError:
        return plain(value)
    return "<timestamp>" if "T" in value else plain(value)


def _shaped(value: object) -> JsonValue:
    """A JSON value with every key and every stable value kept (`_stable`)."""
    found = _JSON.validate_python(value)
    if isinstance(found, dict):
        return {key: _shaped(item) for key, item in sorted(found.items())}
    if isinstance(found, list):
        return [_shaped(item) for item in found]
    return _stable(found) if isinstance(found, str) else found


def _text(value: str) -> JsonValue:
    try:
        return _shaped(_JSON.validate_json(value))
    except ValidationError:
        return plain(value)


async def received(
    rig: Rig, runtime: McpRuntime, identity: AuthIdentity, name: str, args: Mapping[str, JsonValue]
) -> JsonValue:
    """The result of one call as an MCP client receives it, or what the client raised."""
    async with Client(serve(rig, runtime, identity)) as client:
        try:
            raw = await client.call_tool_mcp(name, dict(args))
        except Exception as err:  # the client's own output check
            return {"raised": plain(f"{type(err).__name__}: {err}")}
    return {
        "is_error": raw.isError,
        "text": [_text(part.text) for part in raw.content if isinstance(part, TextContent)],
        "structured": _shaped(raw.structuredContent),
    }


def _posted(card: object) -> JsonValue:
    assert isinstance(card, PostedCard), card
    return {
        "headline": card.headline,
        "facts": list(card.facts),
        "footer": card.footer,
        "buttons": [button.label for button in card.buttons],
    }


async def outcome(
    rig: Rig, runtime: McpRuntime, identity: AuthIdentity, name: str, args: Mapping[str, JsonValue]
) -> JsonValue:
    """What one call does on a clean thread; the cards are cleared after."""
    rig.posted.clear()
    rig.ran.clear()
    result = await received(rig, runtime, identity, name, args)
    stored: list[JsonValue] = [
        {
            "tool": card.tool_name,
            "status": card.status,
            "reference": _JSON.validate_json(plain(json.dumps(card.reference, sort_keys=True))),
        }
        for card in await _cards(rig)
    ]
    async with rig.sessions.begin() as session:
        await session.execute(
            text("delete from host_call_cards where tenant_id = :t"), {"t": rig.tenant_id}
        )
    return {
        "result": result,
        "stored": stored,
        "posted": [_posted(card) for card in rig.posted],
        "reached": [name for name, _, _ in rig.ran],
    }


async def _paths(rig: Rig) -> dict[str, AuthIdentity]:
    quiet = f"grant-{uuid.uuid4()}"
    await _origin(rig, quiet, attended=False)
    return {
        "managed agents chat": _as(rig, "managed_agents"),
        "no conversation": _as(rig, "managed_agents", chat_session_id=None),
        "self-hosted harness": _as(rig, "managed_agents", anthropic_disabled=True),
        "openai": _as(rig, "openai"),
        "gemini": _as(rig, "gemini"),
        "own client": _as(rig, "managed_agents", chat_agent_id=None, chat_session_id=None),
        "routine": _as(rig, "managed_agents", chat_session_id="r", routine_id=uuid.uuid4()),
        "nobody watching, openai": _as(rig, "openai", chat_session_id=quiet),
        "no live turn": _as(rig, "managed_agents", chat_session_id=f"grant-{uuid.uuid4()}"),
    }


async def off_the_rule(rig: Rig, runtime: McpRuntime) -> dict[str, JsonValue]:
    """Each gated call off the owner's rule on each of its paths (`OFF_THE_RULE`)."""
    paths = await _paths(rig)
    revert: dict[str, JsonValue] = {
        "agent_id": str(rig.agent_id),
        "version": 1,
        "origin_context_id": str(await _origin_id(rig)),
    }
    calls = {"publish_report": ("publish", REPORT), "revert_agent": ("revert_agent", revert)}
    found: dict[str, JsonValue] = {}
    for key, (name, args) in calls.items():
        for path in OFF_THE_RULE[key]:
            found[f"{path}/{key}"] = await outcome(rig, runtime, paths[path], name, args)
    return found


def _canonical(value: JsonValue) -> JsonValue:
    """`value` with every list of objects in one order, so a set's order doesn't count."""
    if isinstance(value, dict):
        return {key: _canonical(item) for key, item in value.items()}
    if isinstance(value, list):
        items = [_canonical(item) for item in value]
        if all(isinstance(item, dict) for item in items):
            return sorted(items, key=lambda item: json.dumps(item, sort_keys=True))
        return items
    return value


async def session_tools(rig: Rig, settings: Settings) -> JsonValue:
    """A Managed Agents chat session's pause list among the family's tools, and a hash of
    the tools it is built with."""
    place = FeaturePlace(rig.tenant_id, "discord", _CHANNEL, _THREAD, agent_id=_MA_AGENT)
    snapshot = await resolve_features(rig.sessions, settings, place, keys=TOOLSET_KEYS)
    toolset = SessionToolset.of(snapshot, {}).for_grant(rig.grant)
    asks = SessionAsks(asks_before_publishing=True, server_asked=toolset.server_asked)
    tools: list[dict[str, JsonValue]] = [
        {
            "type": "mcp_toolset",
            "mcp_server_name": DAIMON_SERVER_NAME,
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [],
        }
    ]
    trusted = frozenset({DAIMON_SERVER_NAME})
    out = chat_session_tools(ToolSafetyPolicy(), tools, asks, trusted_servers=trusted)
    assert out is not None
    built = _canonical(_JSON.validate_python(out))
    return {
        "paused": [name for name in _TOOLS if has_confirmation_gate(out, tool_name=name)],
        "hash": hashlib.sha256(json.dumps(built, sort_keys=True).encode()).hexdigest()[:16],
    }


async def schemas(rig: Rig, runtime: McpRuntime) -> JsonValue:
    """Each tool's parameter and output schemas, as served."""
    server = serve(rig, runtime, rig.identity())
    found: dict[str, JsonValue] = {}
    for name in _TOOLS:
        tool = await server.get_tool(name)
        assert tool is not None, name
        found[name] = _JSON.validate_python(
            {"parameters": tool.parameters, "output": tool.output_schema}
        )
    return found


async def record_today(rig: Rig, runtime: McpRuntime) -> dict[str, JsonValue]:
    """Every path by every call of the family, the gated tools off the owner's rule, the
    session's tools and the schemas, with `runtime`'s settings."""
    calls: dict[str, JsonValue] = {}
    for path, identity in (await _paths(rig)).items():
        for entry, (name, args) in ENTRIES.items():
            calls[f"{path}/{entry}"] = await outcome(rig, runtime, identity, name, args)
    calls.update(await off_the_rule(rig, runtime))
    return {
        "calls": calls,
        "session": await session_tools(rig, runtime.settings),
        "schemas": await schemas(rig, runtime),
    }
