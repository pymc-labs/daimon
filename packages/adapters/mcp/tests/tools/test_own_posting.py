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
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import channels, media, publish
from daimon.adapters.mcp.tools._outbound import MessageDraft, ThreadDraft
from daimon.adapters.mcp.tools.discord import ChannelRow, MessageRow, ThreadRow
from daimon.adapters.mcp.tools.slack._models import SlackMessageRow
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.confirmation import prompt_for_tool_call
from daimon.core.mcp_hold import HELD_TOOL_ALLOWLIST
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role
from daimon.core.tool_safety import PUBLISH_TOOLS, ToolCall, ToolSafetyPolicy, decide_tool_call
from daimon.core.turn_hold import TurnHold
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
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
    mcp = FastMCP("test")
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


@pytest.mark.parametrize(
    ("to", "found"),
    [
        ("222", channels.Place("222")),
        ("https://discord.com/channels/111/333", channels.Place("333")),
        ("#general", channels.Place("444", "general")),
        ("General", channels.Place("444", "general")),
    ],
)
async def test_a_place_is_taken_by_id_link_or_name(
    monkeypatch: pytest.MonkeyPatch, to: str, found: channels.Place
) -> None:
    async def listed(*_args: object) -> list[ChannelRow]:
        return [ChannelRow(id="444", name="general", type="text")]

    async def policy(*_args: object) -> object:
        return object()

    monkeypatch.setattr(channels, "_list_channels_impl", listed)
    monkeypatch.setattr(channels, "_read_policy", policy)
    assert await channels.resolve_place(_runtime(), _identity(), to) == found


@pytest.mark.parametrize(
    ("rows", "refusal"),
    [
        (
            [("444", "generals")],
            r'No channel here you can see is called "#general"\. Closest: #generals',
        ),
        ([("444", "general"), ("555", "General")], "More than one channel"),
    ],
)
async def test_a_name_with_no_or_several_matches_does_nothing_and_names_candidates(
    monkeypatch: pytest.MonkeyPatch, rows: list[tuple[str, str]], refusal: str
) -> None:
    async def listed(*_args: object) -> list[ChannelRow]:
        return [ChannelRow(id=i, name=n, type="text") for i, n in rows]

    async def policy(*_args: object) -> object:
        return object()

    sent = _Recorder()
    monkeypatch.setattr(channels, "_list_channels_impl", listed)
    monkeypatch.setattr(channels, "_read_policy", policy)
    monkeypatch.setattr(channels, "send_messages", sent("send", [_SENT]))
    with pytest.raises(ToolError, match=refusal):
        await channels.post_for(
            _runtime(),
            _identity(),
            to="#general",
            text="hi",
            new_thread=None,
            files=None,
            plan=None,
        )
    assert sent.calls == [], "nothing was posted"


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
