"""Per-turn options reach the turn request, and a harness that cannot take one is never asked."""

from __future__ import annotations

import base64
import json
import logging
import traceback
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from mux.contracts.actions import UserMessage
from mux.contracts.events import ImagePart, NativePart, TextPart, VideoPart
from mux.contracts.ids import ModelRef, ResourceRef, Revision, Scope
from mux.contracts.resources import (
    Agent,
    AgentSpec,
    Environment,
    EnvironmentSpec,
    MCPConnection,
    SessionSpec,
    ToolSpec,
)
from mux.drivers.selfhosted import (
    ModelAbilities,
    RepositoryCheckout,
    SelfHostedDriver,
    SelfHostedModels,
    TurnOptions,
    wire,
)
from mux.drivers.selfhosted.options import FILE_NAMESPACE
from mux.drivers.selfhosted.transport import DirectTransport
from mux.errors import ProviderError, UnsupportedCapability
from mux.profiles.selfhosted import LOOP
from pydantic import ValidationError

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="g")
URL = "https://git.example.com/owner/name.git"
TOKEN = "ghp_repository_token_value"
KEYS = "API_KEY=keys-file-secret-value\n"
SECRETS = (TOKEN, "keys-file-secret-value")
ALL = (
    "effort",
    "file_parts",
    "keys_file",
    "repositories",
    "web_search",
    "cost_limit",
    "command_limit",
    "search_tools",
    "video",
    "workers",
)
MESSAGE = UserMessage(content=(TextPart(text="hello"),))
PDF = NativePart(
    namespace=FILE_NAMESPACE,
    version=1,
    payload={
        "media_type": "application/pdf",
        "filename": "report.pdf",
        "data_base64": base64.b64encode(b"%PDF").decode(),
    },
)
VIDEO = VideoPart(media_type="video/mp4", data_base64=base64.b64encode(b"clip").decode())
FULL = TurnOptions(
    web_search=True,
    keys_file=KEYS,
    repositories=(RepositoryCheckout(URL, "owner/name", "main", TOKEN),),
    workers=wire.Workers(max_parallel=2),
    max_cost_usd=Decimal("1.50"),
    command_s=3600,
)


class Fake:
    """Answers the health read, accepts one turn and records the request body."""

    def __init__(self, capabilities: tuple[str, ...]) -> None:
        self.capabilities, self.request = list(capabilities), None

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v0/healthz":
            health = {
                "ok": True,
                "protocol": wire.PROTOCOL,
                "version": "t",
                "capabilities": self.capabilities,
            }
            return httpx.Response(200, json=health)
        if path.endswith("/events"):
            return httpx.Response(200, json={"events": [], "complete": True})
        assert path == "/v0/turns"
        self.request = json.loads(request.content)
        return httpx.Response(202, json={"accepted": True, "turn_id": self.request["turn_id"]})


def _fixed(can: ModelAbilities) -> Any:
    async def abilities(session: ResourceRef, turn_id: str) -> ModelAbilities:
        return can

    return abilities


async def send(
    capabilities: tuple[str, ...] = ALL,
    turn: TurnOptions | None = None,
    *,
    options: dict[str, Any] | None = None,
    tools: tuple[ToolSpec, ...] | None = None,
    servers: tuple[MCPConnection, ...] | None = None,
    message: UserMessage = MESSAGE,
    abilities: ModelAbilities | None = None,
    skills: bool = False,
) -> dict[str, Any] | None:
    """Send one message and return the turn request the harness got (None: none was sent)."""
    fake = Fake(capabilities)

    def ref(kind: str) -> ResourceRef:
        return ResourceRef(
            id=kind, kind=kind, provider="selfhosted", account_scope_id="t", tenant_id="t"
        )

    def record(cls: Any, spec: Any, kind: str) -> Any:
        return cls(
            ref=ref(kind), revision=Revision(local=1), spec=spec, created_at=datetime.now(UTC)
        )

    agent = record(
        Agent,
        AgentSpec(
            name="a",
            model=ModelRef(provider="selfhosted", id="model-x", options=options or {}),
            tools=tools,
            mcp_servers=servers,
        ),
        "agent",
    )
    environment = record(
        Environment, EnvironmentSpec(name="e", execution="self_hosted"), "environment"
    )

    class Static:
        def __init__(self, value: Any) -> None:
            self.value = value

        async def retrieve(self, scope: Scope, ref: ResourceRef) -> Any:
            return self.value

    async with httpx.AsyncClient(transport=httpx.MockTransport(fake.handle)) as client:
        driver = SelfHostedDriver(
            DirectTransport(client, base_url="https://harness", token="t"),
            account_scope_id="t",
            agents=cast(Any, Static(agent)),
            environments=cast(Any, Static(environment)),
            authorization=lambda scope, kind, id_: scope == SCOPE,
            model="model-x",
            turn=turn,
            abilities=None if abilities is None else _fixed(abilities),
            tools_resolver=_with_a_skill if skills else None,
        )
        session = await driver.sessions.create(
            SCOPE,
            SessionSpec(
                agent=ref("agent"),
                agent_revision=Revision(local=1),
                environment=ref("environment"),
                config_revision=1,
            ),
            key="create",
        )
        await driver.events.send(SCOPE, session.ref, [message], key="send")
    return fake.request


async def _with_a_skill(scope: Scope, spec: AgentSpec) -> Any:
    skill = wire.InlineSkill(name="notes", files={"SKILL.md": "Read me."})
    return SimpleNamespace(mcp_servers=[], skills=[skill])


@pytest.mark.parametrize("allowed", [False, True])
@pytest.mark.parametrize("skills", [False, True])
@pytest.mark.parametrize(
    ("capabilities", "tools"),
    [
        (ALL, None),
        (ALL, (ToolSpec(name="glob", kind="builtin"), ToolSpec(name="grep", kind="builtin"))),
        (tuple(c for c in ALL if c != "search_tools"), None),
    ],
)
async def test_a_turn_without_built_ins_runs_none_but_read_for_skills(
    capabilities: tuple[str, ...],
    tools: tuple[ToolSpec, ...] | None,
    skills: bool,
    allowed: bool,
) -> None:
    """Search follows `read` unless named, so it is denied by name, and only where the
    harness lists it: an earlier harness rejects a `glob` or `grep` key."""
    body = await send(
        capabilities, TurnOptions(builtins=lambda: allowed), tools=tools, skills=skills
    )
    plain = await send(capabilities, TurnOptions(), tools=tools, skills=skills)
    assert body is not None and plain is not None
    policy = body["tool_policy"]
    searches = "search_tools" in capabilities
    assert searches or not {"glob", "grep"} & policy.keys()
    if allowed:
        assert policy == plain["tool_policy"]
        return
    off = {"bash", "write", "edit", *(("glob", "grep") if searches else ())}
    assert {name: policy[name] for name in off} == dict.fromkeys(off, "deny")
    if skills:
        assert policy.get("read") == plain["tool_policy"].get("read"), "skills keep `read`"
    else:
        assert policy["read"] == "deny"


async def test_defaults_add_nothing_to_the_request_bytes() -> None:
    plain = await send((), None)
    assert plain is not None
    for capabilities in ((), ALL):
        body = await send(capabilities, TurnOptions())
        assert body is not None
        assert {k: v for k, v in body.items() if k != "open_events"} == plain
    assert not set(plain) & {
        "effort",
        "repositories",
        "secrets",
        "web_search",
        "workers",
    }
    assert plain["limits"].keys() == {"max_tool_calls", "deadline_s"}


async def test_every_option_reaches_the_request() -> None:
    body = await send(
        ALL,
        FULL,
        options={"effort": "high"},
        message=UserMessage(content=(TextPart(text="hi"), PDF)),
    )
    assert body is not None
    assert body["effort"] == "high"
    assert body["web_search"] is True
    assert body["workers"] == {"max_parallel": 2}
    assert body["limits"]["max_cost_usd"] == "1.50"
    assert body["limits"]["command_s"] == 3600
    assert body["repositories"] == [{"url": URL, "path": "owner/name", "ref": "main"}]
    assert body["secrets"] == {"keys_file": KEYS, "repository_tokens": {URL: TOKEN}}
    assert body["input"][1] == {
        "type": "file",
        "media_type": "application/pdf",
        "filename": "report.pdf",
        "data_b64": PDF.payload["data_base64"],
    }


@pytest.mark.parametrize(
    ("needs", "turn", "options", "message", "named"),
    [
        (
            "repositories",
            TurnOptions(repositories=(RepositoryCheckout(URL, "o/n"),)),
            None,
            MESSAGE,
            "repositories",
        ),
        ("keys_file", TurnOptions(keys_file=KEYS), None, MESSAGE, "keys_file"),
        ("web_search", TurnOptions(web_search=True), None, MESSAGE, "web_search"),
        ("cost_limit", TurnOptions(max_cost_usd=Decimal(1)), None, MESSAGE, "cost_limit"),
        ("command_limit", TurnOptions(command_s=3600), None, MESSAGE, "command_limit"),
        ("workers", TurnOptions(workers=wire.Workers(max_parallel=2)), None, MESSAGE, "multiagent"),
        ("file_parts", None, None, UserMessage(content=(PDF,)), "file_parts"),
        ("file_parts", None, None, UserMessage(content=(VIDEO,)), "video_input"),
    ],
)
async def test_an_option_the_harness_does_not_list_is_refused_before_sending(
    needs: str, turn: TurnOptions | None, options: Any, message: UserMessage, named: str
) -> None:
    listed = tuple(name for name in ALL if name != needs)
    sent: dict[str, Any] | None = {}
    with pytest.raises(UnsupportedCapability) as refused:
        sent = await send(listed, turn, options=options, message=message)
    assert refused.value.missing == (named,)
    assert sent == {}, "nothing was sent"
    assert not any(secret in str(refused.value) for secret in SECRETS)


IMAGE = ImagePart(media_type="image/png", data_base64=base64.b64encode(b"png").decode())


async def test_effort_is_sent_only_when_the_model_and_the_harness_take_it(
    caplog: pytest.LogCaptureFixture,
) -> None:
    pick = TurnOptions(effort="low")
    for can, capabilities in (
        (ModelAbilities(), ALL),
        (ModelAbilities(effort=False), ALL),
        (ModelAbilities(), tuple(c for c in ALL if c != "effort")),
    ):
        caplog.clear()
        with caplog.at_level(logging.INFO):
            body = await send(capabilities, pick, options={"effort": "high"}, abilities=can)
        assert body is not None
        sent = can.effort and "effort" in capabilities
        assert body.get("effort") == ("low" if sent else None)
        assert caplog.text.count("selfhosted.effort_dropped") == (0 if sent else 1)


async def test_web_search_follows_the_model() -> None:
    on = TurnOptions(web_search=True)
    body = await send(ALL, on, abilities=ModelAbilities(web_search=False))
    assert body is not None and "web_search" not in body
    body = await send(ALL, on, abilities=ModelAbilities())
    assert body is not None and body["web_search"] is True


async def test_an_input_the_model_cannot_read_becomes_a_line_of_text() -> None:
    message = UserMessage(content=(TextPart(text="look"), IMAGE, VIDEO, PDF))
    body = await send(ALL, message=message, abilities=ModelAbilities(input=frozenset({"text"})))
    assert body is not None
    assert [part["type"] for part in body["input"]] == ["text", "text", "text", "file"]
    assert body["input"][1]["text"] == "An image was attached here. This model can't read images."
    assert body["input"][2]["text"] == "A video was attached here. This model can't read videos."
    body = await send(ALL, message=message, abilities=ModelAbilities())
    assert body is not None
    assert [part["type"] for part in body["input"]] == ["text", "image", "file", "file"]


async def test_a_search_tool_the_harness_does_not_list_is_refused() -> None:
    glob = (ToolSpec(name="glob", kind="builtin"),)
    with pytest.raises(UnsupportedCapability) as refused:
        await send(("open_events",), tools=glob)
    assert refused.value.missing == ("search_tools",)


async def test_video_is_sent_as_a_file_to_watch_with_a_made_up_name() -> None:
    """A video goes out as a watch part; any other file leaves `watch` out of its bytes."""
    body = await send(ALL, message=UserMessage(content=(VIDEO, PDF)))
    assert body is not None
    assert body["input"][0] == {
        "type": "file",
        "media_type": "video/mp4",
        "filename": "video-0.mp4",
        "data_b64": VIDEO.data_base64,
        "watch": True,
    }
    assert "watch" not in body["input"][1], "a file to save keeps the bytes an older harness reads"


CLIP = VideoPart(media_type="video/mp4", data_base64=VIDEO.data_base64, filename="clip.mp4")
SAVED = NativePart(
    namespace=FILE_NAMESPACE,
    version=1,
    payload={"media_type": "video/mp4", "filename": "clip.mp4", "data_base64": CLIP.data_base64},
)


async def test_a_watched_clip_travels_once_under_the_persons_file_name() -> None:
    """The harness saves a watch part as the file, so the plain part with its bytes is dropped."""
    body = await send(ALL, message=UserMessage(content=(CLIP, SAVED, PDF)))
    assert body is not None
    assert [(p["filename"], p.get("watch", False)) for p in body["input"]] == [
        ("clip.mp4", True),
        ("report.pdf", False),
    ]


async def test_a_harness_without_video_gets_the_line_and_the_saved_file() -> None:
    """An older harness never fails a reply over a clip: it gets the line and saves the file."""
    listed = tuple(name for name in ALL if name != "video")
    body = await send(listed, message=UserMessage(content=(CLIP, SAVED)))
    assert body is not None
    assert body["input"] == [
        {"type": "text", "text": "A video was attached here. This model can't read videos."},
        {
            "type": "file",
            "media_type": "video/mp4",
            "filename": "clip.mp4",
            "data_b64": CLIP.data_base64,
        },
    ]


async def test_read_only_runs_no_built_in_and_asks_the_host_for_every_server_tool() -> None:
    tools = (ToolSpec(name="read", kind="builtin"), ToolSpec(name="docs", kind="mcp_toolset"))
    servers = (
        MCPConnection(name="docs", url="https://d"),
        MCPConnection(name="wiki", url="https://w"),
    )
    body = await send(ALL, TurnOptions(read_only=True), tools=tools, servers=servers)
    assert body is not None
    assert body["tool_policy"] == {
        **dict.fromkeys(("bash", "read", "write", "edit", "glob", "grep"), "deny"),
        "docs/*": "ask",
        "wiki/*": "ask",
    }, "a watch report's host decides every server call; no built-in runs"


async def test_the_tool_policy_covers_glob_grep_and_delegate() -> None:
    tools = (ToolSpec(name="read", kind="builtin"),)
    body = await send(ALL, tools=tools)
    assert body is not None
    assert body["tool_policy"] == {
        "bash": "deny",
        "read": "auto",
        "write": "deny",
        "edit": "deny",
        "glob": "deny",
        "grep": "deny",
    }
    body = await send(ALL, FULL, tools=tools)
    assert body is not None
    assert body["tool_policy"]["delegate"] == "auto", "the host turned workers on"
    listed = (*tools, ToolSpec(name="delegate", kind="builtin", permission="ask"))
    body = await send(ALL, FULL, tools=listed)
    assert body is not None
    assert body["tool_policy"]["delegate"] == "ask", "the agent's own permission wins"
    no_workers = tuple(c for c in ALL if c != "workers")
    body = await send(no_workers, tools=listed)
    assert body is not None, "an agent listing delegate runs on a turn without workers"
    assert "delegate" not in body["tool_policy"]
    body = await send(("open_events",), tools=tools)
    assert body is not None
    assert body["tool_policy"].keys() == {"bash", "read", "write", "edit"}, (
        "an older harness has none"
    )


@pytest.mark.parametrize("options", [{"effort": "extreme"}, {"effort": 3}, {"temperature": 1}])
async def test_an_undeclared_model_option_or_effort_is_refused(options: dict[str, Any]) -> None:
    with pytest.raises(UnsupportedCapability):
        await send(ALL, options=options)


async def test_models_admit_effort_and_nothing_else() -> None:
    models = SelfHostedModels("model-x")
    for options, admitted in (
        ({"effort": "low"}, True),
        ({"effort": "x"}, False),
        ({"top_p": 1}, False),
    ):
        result = await models.validate(
            SCOPE, ModelRef(provider="selfhosted", id="model-x", options=options)
        )
        assert result.admitted is admitted


async def test_secrets_stay_out_of_reprs_errors_and_logs(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    shown = [repr(FULL), repr(wire.TurnSecrets(keys_file=KEYS, repository_tokens={URL: TOKEN}))]
    # Two checkouts at one path make the request invalid, and pydantic would quote its input.
    clash = TurnOptions(
        keys_file=KEYS,
        repositories=(
            RepositoryCheckout(URL, "o/n", None, TOKEN),
            RepositoryCheckout("https://git.example.com/owner/other.git", "o/n"),
        ),
    )
    with pytest.raises(ProviderError) as invalid:
        await send(ALL, clash)
    assert invalid.value.native_code == "invalid_turn_options"
    assert invalid.value.__suppress_context__
    shown += [
        str(invalid.value),
        repr(invalid.value),
        "".join(traceback.format_exception(invalid.value)),
    ]
    with pytest.raises(UnsupportedCapability) as refused:
        await send((), FULL)
    shown += [str(refused.value), repr(refused.value)]
    body = await send(ALL, FULL)
    assert body is not None
    shown += [caplog.text]
    request = wire.TurnRequest.model_validate(body)
    shown += [repr(request), str(request)]
    with pytest.raises(ValidationError):
        wire.TurnRequest.model_validate({**body, "secrets": {"keys_file": "x" * 70_000}})
    assert not [text for text in shown if any(secret in text for secret in SECRETS)]


def test_host_tools_may_not_take_a_harness_tool_name() -> None:
    for name in ("glob", "grep", "delegate"):
        with pytest.raises(ValidationError, match="not built-ins"):
            wire.TurnRequest.model_validate(
                {
                    "session_id": "s",
                    "turn_id": "t",
                    "idempotency_key": "k",
                    "model": "m",
                    "instructions": "",
                    "input": [],
                    "mcp_servers": [],
                    "skills": [],
                    "limits": {"max_tool_calls": 1, "deadline_s": 1},
                    "host_tools": [{"name": name}],
                }
            )


def test_the_profile_declares_what_the_driver_does() -> None:
    assert LOOP.core
    for capability in ("thread_workspace_persistence", "skills_bundle"):
        assert LOOP.support_for(capability) == "native"  # type: ignore[arg-type]
    assert LOOP.model_controls == ("effort",)
    assert dict(LOOP.effort_map) == {"low": "low", "medium": "medium", "high": "high"}
    assert LOOP.support_for("steer") == "native"
    assert LOOP.support_for("multiagent") == "unsupported", (
        "the host translates a [self] roster into the harness's workers only without it"
    )
