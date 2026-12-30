"""`post`, `publish` and `attach` run the same steps as the tools they replace.

Each new front and its older tools are called on the same input, and both must reach
the one shared function with the same arguments: the guards below that function
(reach, never-tag, the channel write guard, the card checks) are then the same ones,
pinned by their own tests. What is new is pinned here: the place resolver, what a
post's answer says, and `publish`'s choice of part.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import pytest
from anthropic.types.beta.sessions.beta_managed_agents_agent_mcp_tool_result_event import (
    BetaManagedAgentsAgentMCPToolResultEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_mcp_tool_use_event import (
    BetaManagedAgentsAgentMCPToolUseEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_text_block import BetaManagedAgentsTextBlock
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import channels, media, publish
from daimon.adapters.mcp.tools._outbound import MessageDraft, ThreadDraft
from daimon.adapters.mcp.tools.discord import ChannelRow, MessageRow, ThreadRow
from daimon.adapters.mcp.tools.slack._models import SlackMessageRow
from daimon.adapters.mcp.tools.teams._send import TeamsMessageRow
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.confirmation import prompt_for_tool_call
from daimon.core.mcp_hold import HELD_TOOL_ALLOWLIST
from daimon.core.own_tools import candidate_old_names
from daimon.core.routine_delivery import agent_posted_to
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role, RoutineRow
from daimon.core.tool_safety import PUBLISH_TOOLS, ToolCall, ToolSafetyPolicy, decide_tool_call
from daimon.core.turn import reducers
from daimon.core.turn.state import TurnState
from daimon.core.turn_hold import TurnHold
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from mcp.types import TextContent
from pydantic import SecretStr

from ..harness import auth_identity


def _runtime() -> McpRuntime:
    settings = Settings(
        database=DatabaseSettings(url="postgresql+asyncpg://x/y"),  # pyright: ignore[reportArgumentType]
        anthropic=AnthropicSettings(api_key=SecretStr("k")),
    )
    return McpRuntime(
        session_factory=MagicMock(),  # type: ignore[arg-type]
        client=MagicMock(),  # type: ignore[arg-type]
        settings=settings,
        deployment_default=DeploymentDefault(),
    )


def _identity(platform: str = "discord", **fields: object) -> AuthIdentity:
    return auth_identity(
        uuid.uuid4(), uuid.uuid4(), role=Role.USER, platform=platform, external_id="111", **fields
    )


class _Recorder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, name: str, answer: object) -> Any:
        async def record(*args: object, **kwargs: object) -> object:
            # Every shared function takes (runtime, auth, ...): keep the rest.
            given = {k: v for k, v in kwargs.items() if k != "auth"}
            if len(args) > 2:
                given["args"] = args[2:]
            self.calls.append((name, given))
            return answer

        return record


def _server(
    monkeypatch: pytest.MonkeyPatch, identity: AuthIdentity, register: Any, *modules: Any
) -> FastMCP:
    for module in modules:

        async def auth(_ctx: object) -> AuthIdentity:
            return identity

        monkeypatch.setattr(module, "_auth", auth)
    mcp = MCPTestServer("test")
    register(mcp)
    return mcp


_SENT = MessageRow(id="55", channel_id="222", author_id="9", content="hi", timestamp="t")
_OPENED = ThreadRow(
    id="333", name="Plan", parent_id="222", archived=False, message_count=1, last_activity="t"
)


async def test_post_runs_the_send_and_thread_steps_of_the_tools_it_replaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = _Recorder()
    monkeypatch.setattr(channels, "send_messages", record("send", [_SENT]))
    monkeypatch.setattr(channels, "create_threads", record("thread", [_OPENED]))
    runtime = _runtime()
    mcp = _server(
        monkeypatch, _identity(), lambda m: channels.register_channel_tools(m, runtime), channels
    )
    async with Client(mcp) as client:
        await client.call_tool(
            "send_message", {"channel_id": "222", "content": "hi", "file_handles": ["h1"]}
        )
        posted = await client.call_tool("post", {"to": "222", "text": "hi", "files": ["h1"]})
        await client.call_tool(
            "create_thread", {"channel_id": "222", "name": "Plan", "content": "hi"}
        )
        opened = await client.call_tool("post", {"to": "222", "text": "hi", "new_thread": "Plan"})
    old_send, new_send, old_thread, new_thread = record.calls
    assert old_send == new_send
    assert new_send[1]["args"] == ([MessageDraft(channel_id="222", content="hi")],)
    assert new_send[1]["file_handles"] == ["h1"]
    assert old_thread == new_thread
    assert old_thread[1]["drafts"] == [ThreadDraft(name="Plan", content="hi")]
    # The answer says where the post landed, in `send_message`'s form.
    assert posted.structured_content == {
        "place": "222",
        "parent": None,
        "to_name": None,
        "message": "55",
        "link": "https://discord.com/channels/111/222/55",
    }
    assert opened.structured_content is not None
    assert opened.structured_content["place"] == "333"
    assert opened.structured_content["parent"] == "222"
    # A Discord thread is a channel: no message id, so `delete_post` never gets the thread.
    assert opened.structured_content["message"] is None


async def test_send_messages_gets_the_same_drafts_from_both_fronts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = _Recorder()
    monkeypatch.setattr(channels, "send_messages", record("send", [_SENT]))
    runtime = _runtime()
    mcp = _server(
        monkeypatch, _identity(), lambda m: channels.register_channel_tools(m, runtime), channels
    )
    async with Client(mcp) as client:
        await client.call_tool("send_message", {"channel_id": "222", "content": "hi"})
        await client.call_tool("post", {"to": "222", "text": "hi"})
    [(_, old), (_, new)] = record.calls
    assert old == new, "the same drafts, plan and files"


async def test_a_new_thread_takes_no_files(monkeypatch: pytest.MonkeyPatch) -> None:
    record = _Recorder()
    monkeypatch.setattr(channels, "create_threads", record("thread", [_OPENED]))
    with pytest.raises(ToolError, match="opens with text only"):
        await channels.post_for(
            _runtime(), _identity(), to="222", text="hi", new_thread="Plan", files=["h1"], plan=None
        )
    assert record.calls == [], "nothing was opened"


async def test_a_slack_thread_is_named_by_its_channel_and_root(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = SlackMessageRow(ts="1717.1", text="hi")
    monkeypatch.setattr(channels, "create_threads", _Recorder()("thread", [root]))
    result = await channels.post_for(
        _runtime(),
        _identity("slack"),
        to="C0123",
        text="hi",
        new_thread="Plan",
        files=None,
        plan=None,
    )
    assert (result.place, result.parent, result.message) == ("C0123:1717.1", "C0123", "1717.1")


def _here(
    monkeypatch: pytest.MonkeyPatch,
    channel_rows: list[tuple[str, str, str]],
    threads: list[tuple[str, str]] = (),  # type: ignore[assignment]
) -> _Recorder:
    """A server with these channels (id, name, kind) and visible threads (id, name); the
    recorder holds what `post` sent."""

    async def listed(*_args: object) -> list[ChannelRow]:
        return [ChannelRow(id=i, name=n, type=k) for i, n, k in channel_rows]

    async def visible(*_args: object) -> list[ThreadRow]:
        return [
            ThreadRow(
                id=i, name=n, parent_id="1", archived=False, message_count=1, last_activity="t"
            )
            for i, n in threads
        ]

    async def policy(*_args: object) -> object:
        return object()

    sent = _Recorder()
    monkeypatch.setattr(channels, "_list_channels_impl", listed)
    monkeypatch.setattr(channels, "_list_visible_threads_impl", visible)
    monkeypatch.setattr(channels, "_read_policy", policy)
    monkeypatch.setattr(channels, "send_messages", sent("send", [_SENT]))
    return sent


async def _post(to: str, platform: str = "discord", **kwargs: Any) -> channels.PostResult:
    base: dict[str, Any] = {"text": "hi", "new_thread": None, "files": None, "plan": None}
    return await channels.post_for(_runtime(), _identity(platform), to=to, **(base | kwargs))


_SERVER = [("444", "general", "text"), ("445", "General", "voice"), ("446", "GENERAL", "category")]


@pytest.mark.parametrize(
    ("to", "platform", "place"),
    [
        ("222", "discord", "222"),
        ("https://discord.com/channels/111/333", "discord", "333"),
        ("https://discord.com/channels/111/222/threads/333", "discord", "333"),
        # A message's link: the post goes where the message is, here thread 333.
        ("https://discord.com/channels/111/333/9001", "discord", "333"),
        # Voice channels and categories are not places to post: "general" is the text one.
        ("#general", "discord", "444"),
        ("Planning", "discord", "777"),
        # A Slack message's permalink is its thread; a reply's is its parent's thread.
        (
            "https://acme.slack.com/archives/C0123ABC/p1717171717123456",
            "slack",
            "C0123ABC:1717171717.123456",
        ),
        (
            "https://acme.slack.com/archives/C0123ABC/p1717171717123456?thread_ts=1717171700.000100",
            "slack",
            "C0123ABC:1717171700.000100",
        ),
    ],
)
async def test_post_lands_where_its_to_names_by_id_link_or_name(
    monkeypatch: pytest.MonkeyPatch, to: str, platform: str, place: str
) -> None:
    sent = _here(monkeypatch, _SERVER, threads=[("777", "Planning")])
    result = await _post(to, platform)
    assert result.place == place
    [(_, given)] = sent.calls
    assert given["args"] == ([MessageDraft(channel_id=place, content="hi")],)


@pytest.mark.parametrize(
    ("to", "threads", "refusal"),
    [
        ("https://discord.com/channels/999/222", [], "another server"),
        (
            "https://discord.com/channels/111/222/333/extra",
            [],
            "names no channel, thread or message",
        ),
        ("#general", [("778", "general")], "More than one channel or thread"),
        ("#generals", [], r'No channel or thread here you can see is called "#generals"\. Closest'),
    ],
)
async def test_a_place_post_cannot_name_exactly_posts_nothing(
    monkeypatch: pytest.MonkeyPatch, to: str, threads: list[tuple[str, str]], refusal: str
) -> None:
    sent = _here(monkeypatch, _SERVER, threads=threads)
    with pytest.raises(ToolError, match=refusal):
        await _post(to)
    assert sent.calls == [], "nothing was posted"


async def test_an_empty_new_thread_title_posts_a_message_as_the_rules_read_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent = _here(monkeypatch, _SERVER)
    opened = _Recorder()
    monkeypatch.setattr(channels, "create_threads", opened("thread", [_OPENED]))
    await _post("222", new_thread="")
    assert opened.calls == [] and len(sent.calls) == 1
    assert candidate_old_names("post", {"new_thread": ""}) == {"send_message"}


async def test_a_teams_thread_is_the_conversation_its_root_opened(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = TeamsMessageRow(
        conversation_id="19:abc@thread.tacv2;messageid=9", activity_id="9", text="hi"
    )
    monkeypatch.setattr(channels, "create_threads", _Recorder()("thread", [root]))
    result = await _post("19:abc@thread.tacv2", "teams", new_thread="Plan")
    assert (result.place, result.parent, result.message) == (
        "19:abc@thread.tacv2;messageid=9",
        "19:abc@thread.tacv2",
        "9",
    )


@pytest.mark.parametrize(
    ("what", "inputs", "internal", "expected"),
    [
        (
            "notebook",
            {"keep_days": 5, "permanent": False, "editable": True},
            "notebook_upload",
            {"slug": "s", "permanent": False, "editable": True, "ttl_days": 5},
        ),
        (
            "attachment",
            {"name": "data.csv"},
            "attachment_upload",
            {"slug": "s", "name": "data.csv"},
        ),
    ],
)
async def test_publish_calls_the_older_tools_steps_with_its_own_card_name(
    monkeypatch: pytest.MonkeyPatch,
    what: str,
    inputs: dict[str, object],
    internal: str,
    expected: dict[str, object],
) -> None:
    record = _Recorder()
    monkeypatch.setattr(publish, internal, record(internal, {"upload_url": "u", "slug": "s"}))
    monkeypatch.setattr(publish, "capability_refusal", record("capability", None))
    await publish.publish_for(
        _runtime(),
        _identity(),
        what=what,  # type: ignore[arg-type]
        slug="s",
        title=None,
        recipients=None,
        cap_usd=None,
        name=inputs.get("name"),  # type: ignore[arg-type]
        keep_days=inputs.get("keep_days"),  # type: ignore[arg-type]
        permanent=bool(inputs.get("permanent")),
        editable=bool(inputs.get("editable")),
        agent=None,
        origin_context_id="o1",
    )
    [capability, called] = record.calls
    assert capability[0] == "capability"
    assert called[0] == internal
    assert called[1] == {**expected, "origin_context_id": "o1", "tool_name": "publish"}


async def _publish(**kwargs: Any) -> dict[str, object]:
    base: dict[str, Any] = {
        "what": "report",
        "slug": "s",
        "title": None,
        "recipients": None,
        "cap_usd": None,
        "name": None,
        "keep_days": None,
        "permanent": False,
        "editable": False,
        "agent": None,
        "origin_context_id": None,
    }
    identity = kwargs.pop("identity", _identity())
    return await publish.publish_for(_runtime(), identity, **(base | kwargs))


@pytest.mark.parametrize(
    ("kwargs", "refusal"),
    [
        ({"what": "report", "name": "x.csv"}, "name: not for a report"),
        ({"what": "notebook", "title": "T"}, "title: not for a notebook"),
        ({"what": "report", "title": "T"}, "A report needs recipients, cap_usd"),
        ({"what": "attachment"}, "An attachment needs `name`"),
    ],
)
async def test_publish_refuses_inputs_of_another_part_and_missing_ones(
    monkeypatch: pytest.MonkeyPatch, kwargs: dict[str, object], refusal: str
) -> None:
    record = _Recorder()
    monkeypatch.setattr(publish, "capability_refusal", record("capability", None))
    for internal in ("notebook_upload", "attachment_upload", "_publish_report_impl"):
        monkeypatch.setattr(publish, internal, record(internal, {}))
    with pytest.raises(ToolError, match=refusal):
        await _publish(**kwargs)
    assert all(name == "capability" for name, _ in record.calls), "nothing was published"


async def test_a_held_turn_publishes_no_report_and_a_part_that_is_off_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(publish, "capability_refusal", _Recorder()("capability", None))
    held = _identity(hold=TurnHold(platform="discord", channel_id="222", client=True))
    with pytest.raises(ToolError, match="publishes no report"):
        await _publish(identity=held, title="T", recipients=[], cap_usd=1.0)
    assert {"post", "publish"} <= HELD_TOOL_ALLOWLIST.keys()

    monkeypatch.setattr(
        publish, "capability_refusal", _Recorder()("capability", "Reports are off.")
    )
    with pytest.raises(ToolError, match="Reports are off"):
        await _publish(title="T", recipients=[], cap_usd=1.0)


def test_publish_waits_where_the_older_tools_wait_and_shows_their_card() -> None:
    assert "publish" in PUBLISH_TOOLS
    call = ToolCall(
        tool_use_id="t",
        server_name="daimon-mcp",
        tool_name="publish",
        input={"what": "notebook", "slug": "churn", "keep_days": 5},
    )
    unattended = decide_tool_call(
        ToolSafetyPolicy(), call, attended=False, trusted_servers=frozenset({"daimon-mcp"})
    )
    assert (unattended.outcome, unattended.reason) == ("deny", "unattended_publish")
    prompt = prompt_for_tool_call(call, requester_platform_user_id="u", now=datetime.now(UTC))
    old = prompt_for_tool_call(
        call.model_copy(
            update={
                "tool_name": "create_notebook_upload_url",
                "input": {"slug": "churn", "ttl_days": 5},
            }
        ),
        requester_platform_user_id="u",
        now=datetime.now(UTC),
    )
    assert (prompt.title, prompt.detail_lines) == (old.title, old.detail_lines)


async def test_attach_stages_the_file_as_create_file_upload_url_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = _Recorder()
    staged = media.StagedUpload(handle_id="h1", display_filename="chart.png", upload_url="u1")
    monkeypatch.setattr(media, "stage_file_upload", record("stage", staged))
    runtime = _runtime()
    mcp = _server(
        monkeypatch, _identity(), lambda m: media.register_upload_tool(m, runtime=runtime), media
    )
    async with Client(mcp) as client:
        await client.call_tool(
            "create_file_upload_url", {"title": "chart", "mime_type": "image/png"}
        )
        attached = await client.call_tool("attach", {"title": "chart", "mime_type": "image/png"})
    [(_, old), (_, new)] = record.calls
    assert old == new == {"title": "chart", "mime_type": "image/png"}
    assert attached.structured_content == {
        "handle_id": "h1",
        "file_name": "chart.png",
        "upload_url": "u1",
        "max_mb": media.MAX_UPLOAD_BYTES // 1_000_000,
    }


@pytest.mark.parametrize("proxied", [False, True])
async def test_routine_delivery_reads_where_a_real_post_answer_landed(
    monkeypatch: pytest.MonkeyPatch, proxied: bool
) -> None:
    """The answer as FastMCP renders it, carried in Managed Agents' own result events and
    folded by the turn reducer: a routine whose run posted there is not posted again."""
    monkeypatch.setattr(channels, "send_messages", _Recorder()("send", [_SENT]))
    runtime = _runtime()
    mcp = _server(
        monkeypatch, _identity(), lambda m: channels.register_channel_tools(m, runtime), channels
    )
    async with Client(mcp) as client:
        answer = await client.call_tool("post", {"to": "222", "text": "done"})
    content = [
        BetaManagedAgentsTextBlock(type="text", text=item.text)
        for item in answer.content
        if isinstance(item, TextContent)
    ]
    arguments = {"to": "222", "text": "done"}
    use = BetaManagedAgentsAgentMCPToolUseEvent(
        id="use-1",
        type="agent.mcp_tool_use",
        name="call_tool" if proxied else "post",
        input={"name": "post", "arguments": arguments} if proxied else arguments,
        mcp_server_name="daimon-mcp",
        processed_at=datetime.now(UTC),
    )
    result = BetaManagedAgentsAgentMCPToolResultEvent(
        id="result-1",
        type="agent.mcp_tool_result",
        mcp_tool_use_id="use-1",
        content=content,
        is_error=False,
        processed_at=datetime.now(UTC),
    )
    state = reducers.apply(reducers.apply(TurnState(), use), result)
    now = datetime.now(UTC)
    routine = RoutineRow.model_validate(
        {
            "id": uuid.uuid4(),
            "tenant_id": uuid.uuid4(),
            "created_by_user_id": "U1",
            "agent_id": "ag",
            "agent_name": "daimon",
            "cron_expr": "0 9 * * 1",
            "timezone": "UTC",
            "trigger_message": "go",
            "enabled": True,
            "next_fire_at": None,
            "last_fired_at": None,
            "last_error": None,
            "last_result_tail": None,
            "delivery_payload": None,
            "destination_kind": "channel",
            "destination_id": "222",
            "created_at": now,
            "updated_at": now,
        }
    )
    assert agent_posted_to(state, routine)
    assert not agent_posted_to(state, routine.model_copy(update={"destination_id": "999"}))
