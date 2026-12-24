"""What a person reads when an Action's tool call fails, and when it counts as sent."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast, get_args

import anthropic
import httpx
import pytest
from daimon.core.mcp_tool_call import CallFailure, McpCallError
from daimon.core.mcp_tool_call import mcp_tool_session as real_mcp_tool_session
from daimon.core.own_tools import RETRY_HINT
from daimon.core.tool_safety import ResolvedAgentToolRule, ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import RuleLookup
from daimon.core.workflows import tool_client
from daimon.core.workflows.action_step import NotClaimed, ToolFailed
from daimon.core.workflows.tool_client import McpToolClient, failure_text
from daimon.testing.wire import compare_wire, recorded_transport

URL = "https://mcp.example.com/mcp"
CALL_WIRE = [
    json.loads(line)
    for line in Path(__file__).with_name("workflow_tool_wire.jsonl").read_text().splitlines()
]
KINDS = (*get_args(CallFailure), "unavailable")
ROOT = Path(__file__).resolve().parents[4]
#: Each sentence of the sign-in hint that says what works, and the test that backs it.
SIGN_IN_CLAIMS = {
    "An agent step can use the sign-in of the person the workflow runs as.": (
        "packages/adapters/scheduler/tests/test_workflow_agent_lanes.py",
        "test_a_steps_session_signs_in_as_the_person_the_run_runs_as",
    ),
}


def _client(
    monkeypatch: pytest.MonkeyPatch,
    *,
    token: str | None = "t",
    stored: bool = False,
    enter: McpCallError | float | None = None,
    call: McpCallError | float | None = None,
    seen: list[str | None] | None = None,
    rules: ResolvedAgentToolRule | Literal[False] | None = False,
) -> McpToolClient:
    """A client whose server fails at `initialize` (`enter`) or at `tools/call` (`call`); a
    number is seconds the server takes to answer there. `seen` gets each session's token,
    then "tools/call". `rules` is the agent rule every lookup reads (False: none read)."""
    agent = SimpleNamespace(
        mcp_servers=[SimpleNamespace(name="notion", url=URL)],
        tools=[
            SimpleNamespace(
                type="mcp_toolset", mcp_server_name="notion", configs=[], default_config=None
            )
        ],
    )

    async def _agent(self: McpToolClient, work: object) -> tuple[str, Any]:
        return "agent", agent

    async def _token(self: McpToolClient, work: object, agent_id: str, url: str) -> str | None:
        return token

    async def _stored(self: McpToolClient, work: object, agent_id: str, url: str) -> bool:
        return stored

    async def step(outcome: McpCallError | float | None) -> None:
        if isinstance(outcome, McpCallError):
            raise outcome
        if outcome is not None:
            await asyncio.sleep(outcome)

    async def call_tool(name: str, args: object) -> str:
        if seen is not None:
            seen.append("tools/call")
        await step(call)
        return "ok"

    @asynccontextmanager
    async def session(url: str, token: str | None, **_: object) -> AsyncIterator[SimpleNamespace]:
        if seen is not None:
            seen.append(token)
        await step(enter)
        yield SimpleNamespace(call_tool=call_tool)

    def lookup(*_: object, **__: object) -> RuleLookup:
        async def read(call: ToolCall) -> ResolvedAgentToolRule | None:
            return None if rules is False else rules

        return read

    monkeypatch.setattr(McpToolClient, "_agent", _agent)
    monkeypatch.setattr(McpToolClient, "_token", _token)
    monkeypatch.setattr(McpToolClient, "_stored", _stored)
    monkeypatch.setattr(tool_client, "mcp_tool_session", session)
    monkeypatch.setattr(tool_client, "agent_rule_lookup", lookup)
    policy = ToolSafetyPolicy(enabled=rules is not False, agent_rules=True)
    settings = cast(Any, SimpleNamespace(tool_safety=policy, mcp=SimpleNamespace(public_url=None)))
    return McpToolClient(cast(Any, None), cast(Any, None), settings, cast(Any, None))


WORK: Any = SimpleNamespace(run=SimpleNamespace(tenant_id=uuid.uuid4()))


async def _failure(client: McpToolClient, timeout_s: float | None = None) -> ToolFailed:
    with pytest.raises(ToolFailed) as caught:
        await client.call(WORK, URL, "notion-get-self", {}, timeout_s=timeout_s)
    return caught.value


@pytest.mark.parametrize("kind", KINDS)
def test_every_failure_kind_says_what_happened_and_what_to_do(kind: str) -> None:
    text, step = failure_text(kind, "notion")
    assert "notion" in text.lower() and "_" not in text and f"({kind})" not in text, text
    assert "Try again" not in text, "the next step is kept apart, for where the call never went out"
    assert step.endswith("."), f"a step to take: {step!r}"


def test_the_sign_in_claims_name_real_tests() -> None:
    text, _ = failure_text("refused", "notion", no_sign_in=True)
    for claim, (path, name) in SIGN_IN_CLAIMS.items():
        assert claim in text, f"the hint no longer says {claim!r}"
        assert f"def {name}(" in (ROOT / path).read_text(), f"{path}::{name} backs {claim!r}"


@pytest.mark.parametrize("status", [401, 403])
async def test_a_sign_in_refusal_at_initialize_names_the_missing_sign_in(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """A server signed in per person answers 401 before any call; nothing went out."""
    client = _client(monkeypatch, token=None, enter=McpCallError("refused", status=status))
    err = await _failure(client)
    assert (err.sent, err.transient) == (False, False)
    assert "no sign-in of its own for notion" in str(err), str(err)
    assert "Ask an admin to connect notion" in err.step, err.step


@pytest.mark.parametrize(
    ("token", "stored", "enter", "hint", "transient"),
    [
        (None, False, McpCallError("refused", status=503), False, True),
        (None, False, McpCallError("refused", status=429), False, True),
        (None, False, McpCallError("refused", status=404), False, False),
        (None, False, McpCallError("refused"), False, False),
        (None, True, McpCallError("refused", status=401), False, False),
        ("t", False, McpCallError("refused", status=401), False, False),
        (None, False, McpCallError("refused", status=401), True, False),
    ],
)
async def test_the_sign_in_hint_shows_only_when_a_sign_in_was_refused_and_none_is_kept(
    monkeypatch: pytest.MonkeyPatch,
    token: str | None,
    stored: bool,
    enter: McpCallError,
    hint: bool,
    transient: bool,
) -> None:
    """An outage is retried and never blamed on a missing sign-in; a stored credential that
    could not be read (no keys) is not "no sign-in" either."""
    err = await _failure(_client(monkeypatch, token=token, stored=stored, enter=enter))
    assert ("no sign-in" in str(err), err.transient, err.sent) == (hint, transient, False), str(err)


@pytest.mark.parametrize(
    ("enter", "call", "sent", "transient"),
    [
        (McpCallError("refused", status=401), None, False, False),
        (McpCallError("timeout"), None, False, True),
        (None, McpCallError("refused", status=502), True, True),
        (None, McpCallError("transport"), True, True),
        (None, McpCallError("tool_error"), True, False),
        (30, None, False, True),
        (None, 30, True, True),
    ],
)
async def test_a_failure_is_sent_only_once_the_call_went_out(
    monkeypatch: pytest.MonkeyPatch,
    enter: McpCallError | float | None,
    call: McpCallError | float | None,
    sent: bool,
    transient: bool,
) -> None:
    """Running out of time counts as sent only if `tools/call` had started."""
    client = _client(monkeypatch, enter=enter, call=call)
    err = await _failure(client, timeout_s=0.05)
    assert (err.sent, err.transient) == (sent, transient), str(err)
    assert "Try again" not in str(err), "the step is kept apart"


async def test_a_call_signs_in_with_the_agents_own_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An Action is signed in as the agent, not as a person."""
    seen: list[str | None] = []
    client = _client(monkeypatch, token="agent-token", seen=seen)
    result = await client.call(WORK, URL, "notion-get-self", {})
    assert (result, seen) == ("ok", ["agent-token", "tools/call"]), seen


async def test_an_agents_tool_call_keeps_its_complete_upstream_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The existing agent credential reaches a real MCP session's outgoing requests."""
    client = _client(monkeypatch, token="agent-token")
    requests: list[httpx.Request] = []

    def upstream(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        message = json.loads(request.content)
        if message["method"] == "notifications/initialized":
            return httpx.Response(202)
        result: dict[str, Any] = (
            {"protocolVersion": "2025-06-18", "capabilities": {}}
            if message["method"] == "initialize"
            else {"content": [{"type": "text", "text": "ok"}]}
        )
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})

    async def public(_host: str, _port: int) -> str:
        return "93.184.216.34"

    def session(url: str, token: str | None, **kwargs: Any) -> Any:
        return real_mcp_tool_session(
            url, token, resolve=public, transport=recorded_transport(upstream, CALL_WIRE), **kwargs
        )

    monkeypatch.setattr(tool_client, "mcp_tool_session", session)
    assert await client.call(WORK, URL, "notion-get-self", {}) == "ok"
    assert len(requests) == len(CALL_WIRE)
    for sent, recorded in zip(requests, CALL_WIRE, strict=True):
        compare_wire(sent, recorded)


@pytest.mark.parametrize(
    ("rule", "asked", "runs"),
    [(None, False, True), ("deny", True, False), ("ask", False, False), ("ask", True, True)],
)
async def test_the_agents_tool_rules_at_the_steps_channel_decide_the_call(
    monkeypatch: pytest.MonkeyPatch, rule: str | None, asked: bool, runs: bool
) -> None:
    """A call reads the agent's rules as a step's turn does, at its channel: a deny refuses,
    and an ask refuses unless a person approved this exact call. Nothing went out."""
    resolved = None if rule is None else ResolvedAgentToolRule.model_validate({"rule": rule})
    channels: list[object] = []
    client = _client(monkeypatch, rules=resolved)
    lookup = tool_client.agent_rule_lookup

    def spy(*args: Any, **kwargs: Any) -> RuleLookup:
        channels.append(kwargs.get("channel_id"))
        return lookup(*args, **kwargs)

    monkeypatch.setattr(tool_client, "agent_rule_lookup", spy)
    if runs:
        assert await client.call(WORK, URL, "notion-get-self", {}, asked=asked, channel="C1")
    else:
        with pytest.raises(ToolFailed) as caught:
            await client.call(WORK, URL, "notion-get-self", {}, asked=asked, channel="C1")
        assert not caught.value.sent, "a refused call never went out"
    assert channels == ["C1"], "the rules are read at the step's channel"


@pytest.mark.parametrize(
    ("enter", "won", "claimed", "called"),
    [
        (None, True, True, True),
        (None, False, True, False),
        (McpCallError("transport"), True, False, False),
    ],
    ids=["sends", "lost claim", "initialize fails"],
)
async def test_a_send_is_claimed_once_everything_before_tools_call_worked(
    monkeypatch: pytest.MonkeyPatch,
    enter: McpCallError | None,
    won: bool,
    claimed: bool,
    called: bool,
) -> None:
    """A write that fails before it goes out is never claimed, so it never reads as maybe
    sent; a claim another worker holds sends nothing."""
    seen: list[str | None] = []
    claims: list[bool] = []

    async def claim() -> bool:
        claims.append(won)
        return won

    call = _client(monkeypatch, enter=enter, seen=seen).call(
        WORK, URL, "create_page", {}, claim=claim
    )
    if called:
        assert await call == "ok", "the call went out"
    else:
        with pytest.raises(ToolFailed if enter else NotClaimed):
            await call
    assert (bool(claims), "tools/call" in seen) == (claimed, called), (claims, seen)


async def test_an_agent_that_cannot_be_loaded_fails_the_call_before_it_goes_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The agent's lookup failing is a failure before `tools/call`, which a retry may pass."""
    client = _client(monkeypatch)

    async def unreachable(self: McpToolClient, work: object) -> tuple[str, Any]:
        raise anthropic.APIConnectionError(request=httpx.Request("GET", "https://api.example.com"))

    monkeypatch.setattr(McpToolClient, "_agent", unreachable)
    err = await _failure(client)
    assert (err.sent, err.transient) == (False, True), str(err)


async def test_an_own_tool_runs_as_the_run_as_person_on_a_one_call_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from contextlib import nullcontext

    from daimon.core.lead_intake_execution import WorkflowExecution
    from pydantic import SecretStr

    minted: dict[str, Any] = {}
    revoked: list[uuid.UUID] = []
    seen: list[tuple[str, str | None, str]] = []

    async def mint(_s: object, **kw: Any) -> str:
        minted.update(kw)
        return "one-call"

    async def revoke(_s: object, *, jti: uuid.UUID, now: object) -> None:
        revoked.append(jti)

    @asynccontextmanager
    async def session(url: str, token: str | None, **_: object) -> AsyncIterator[SimpleNamespace]:
        async def call_tool(name: str, args: object) -> str:
            seen.append((url, token, name))
            return "window"

        yield SimpleNamespace(call_tool=call_tool)

    async def targets(_work: object) -> tuple[str, str]:
        return "agent_1", "env_1"

    monkeypatch.setattr(tool_client, "mint_agent_mcp_token", mint)
    monkeypatch.setattr(tool_client, "revoke_mcp_token", revoke)
    monkeypatch.setattr(tool_client, "mcp_tool_session", session)
    own = "https://daimon.example.com/mcp"
    mcp = SimpleNamespace(public_url=own, jwt_secret=SecretStr("k" * 32))
    settings = cast(Any, SimpleNamespace(mcp=mcp))
    sm = cast(Any, SimpleNamespace(begin=nullcontext))
    client = McpToolClient(cast(Any, None), sm, settings, targets)
    run = SimpleNamespace(id=uuid.uuid4(), tenant_id=uuid.uuid4(), run_as_account_id=uuid.uuid4())
    work: Any = SimpleNamespace(run=run, step=SimpleNamespace(id=uuid.uuid4()))
    assert await client.server_url(work, "daimon-mcp") == own
    with pytest.raises(ToolFailed) as refused:
        await client.call(work, own, "remember", {})
    assert not refused.value.sent and not minted, "an unlisted own tool never gets a credential"
    assert await client.call(work, own, "read_window", {}) == "window"
    assert seen == [(own, "one-call", "read_window")]
    assert minted["account_id"] == run.run_as_account_id, "as the run-as person"
    assert minted["workflow_execution"] == WorkflowExecution(run.id, work.step.id)
    assert (minted["action_step"], minted["surface"]) == (True, "provider_turn")
    assert revoked == [minted["jti"]], "the credential ends with the call"

    async def unreachable(_work: object) -> tuple[str, str]:
        raise anthropic.APIConnectionError(request=httpx.Request("GET", "https://api.example.com"))

    down = McpToolClient(cast(Any, None), sm, settings, unreachable)
    with pytest.raises(ToolFailed) as failed:
        await down.call(work, own, "read_window", {})
    assert (failed.value.sent, failed.value.transient) == (False, True), (
        "a lost agent fails the step"
    )

    @asynccontextmanager
    async def refusing(
        _url: str, _token: str | None, **_: object
    ) -> AsyncIterator[SimpleNamespace]:
        async def call_tool(_name: str, _args: object) -> str:
            raise McpCallError("tool_error", text=f"Discord failed a page. {RETRY_HINT}")

        yield SimpleNamespace(call_tool=call_tool)

    monkeypatch.setattr(tool_client, "mcp_tool_session", refusing)
    with pytest.raises(ToolFailed, match="Discord failed a page") as failed:
        await client.call(work, own, "read_window", {})
    assert failed.value.transient, "Daimon's own words say a retry may help"
