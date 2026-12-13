"""What a person reads when an Action's tool call fails, and when it counts as sent."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast, get_args

import anthropic
import httpx
import pytest
from daimon.core import space_reads
from daimon.core.mcp_tool_call import CallFailure, McpCallError
from daimon.core.tool_safety import ResolvedAgentToolRule, ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import SWITCH_UNREAD_STEP, SWITCH_UNREAD_WHAT, RuleLookup
from daimon.core.workflows import tool_client
from daimon.core.workflows.action_step import NotClaimed, ToolFailed
from daimon.core.workflows.tool_client import McpToolClient, failure_text

URL = "https://mcp.example.com/mcp"
KINDS = (*get_args(CallFailure), "unavailable")
ROOT = Path(__file__).resolve().parents[4]
#: Each sentence of the sign-in hint that says what works, and the test that backs it.
SIGN_IN_CLAIMS = {
    "An agent step can use the sign-in of the person the workflow runs as.": (
        "packages/adapters/scheduler/tests/test_workflow_agent_lanes.py",
        "test_a_steps_session_signs_in_as_the_person_the_run_runs_as",
    ),
}


def _off_switch(*_: object, **__: object) -> space_reads.Switch:
    return space_reads.Switch(False)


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

    async def _token(
        self: McpToolClient, work: object, agent_id: str, url: str, **_: object
    ) -> str | None:
        return token

    async def _stored(
        self: McpToolClient, work: object, agent_id: str, url: str, **_: object
    ) -> bool:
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
    # The `spaces` switch is Off: the read by agent, as before Spaces.
    monkeypatch.setattr(space_reads.Switch, "read", _off_switch)
    policy = ToolSafetyPolicy(enabled=rules is not False, agent_rules=True)
    settings = cast(Any, SimpleNamespace(tool_safety=policy))
    return McpToolClient(cast(Any, None), cast(Any, None), settings, cast(Any, None))


WORK: Any = SimpleNamespace(run=SimpleNamespace(tenant_id=uuid.uuid4(), run_as_account_id=None))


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


def _unknown_switch(*_: object, **__: object) -> space_reads.Switch:
    """`Switch.read` when the feature read fails: a switch with no value."""
    return space_reads.Switch.unknown("a test")


async def test_a_step_with_no_value_for_the_switch_sends_nothing_and_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A real call: with no value for the `spaces` switch the step reads no key, sends
    nothing, and fails as a step held by a Space's rule fails, word for word: Daimon
    couldn't check the team's settings, try again, and a later attempt may get past it."""
    seen: list[str | None] = []
    client = _client(monkeypatch, token="agent-token", seen=seen)
    monkeypatch.setattr(space_reads.Switch, "read", _unknown_switch)
    err = await _failure(client)
    held = await _failure(
        _client(monkeypatch, rules=space_reads.SwitchUnreadRule.model_validate({"rule": "deny"}))
    )
    assert (str(err), err.step, err.sent, err.transient) == (
        str(held),
        held.step,
        held.sent,
        held.transient,
    ), "a step held for its key reads as one held for a rule"
    assert (str(err), err.step) == (SWITCH_UNREAD_WHAT, SWITCH_UNREAD_STEP)
    assert seen == [], "no session was opened, with or without a key"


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
    ("rule", "says"), [("deny", "refuses this tool"), ("ask", "asks a person")]
)
async def test_a_rule_met_because_the_step_has_no_place_says_so_and_what_to_do(
    monkeypatch: pytest.MonkeyPatch, rule: str, says: str
) -> None:
    """A step with no channel meets the strictest rule set anywhere (`PlacelessRule`): the
    failure says Daimon couldn't tell where the step runs, and how to give it one."""
    client = _client(monkeypatch, rules=space_reads.PlacelessRule.model_validate({"rule": rule}))
    failed = await _failure(client)
    assert "couldn't tell which channel this step runs in" in str(failed) and says in str(failed)
    assert failed.step == "Give the workflow a home channel, or ask an admin."
    assert not failed.sent


@pytest.mark.parametrize("rule", ["deny", "ask"])
async def test_a_space_s_rule_held_because_the_switch_has_no_value_says_so_and_what_to_do(
    monkeypatch: pytest.MonkeyPatch, rule: str
) -> None:
    """A Space's restriction a step meets because Daimon had no value for the workspace's
    Spaces switch (`SwitchUnreadRule`): the failure says Daimon couldn't check the
    workspace's settings and to try again, never that the step has no channel, and a
    retry may get past it."""
    client = _client(monkeypatch, rules=space_reads.SwitchUnreadRule.model_validate({"rule": rule}))
    failed = await _failure(client)
    assert str(failed) == (
        "Daimon couldn't check your team's settings just now, so it held this back."
    )
    assert failed.step == "Try again in a moment. If it keeps happening, ask an admin or an owner."
    assert not failed.sent and failed.transient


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
