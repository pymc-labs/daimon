"""The stored card for a call the owner's rule asks on, on every model provider.

On `test_host_call_gate`'s rig: real Postgres, the real gate, press and wake code, and an MCP
client in process. The tool is made up and on the owner's rule; the rig hands the gate its
table and presentations (`HostCallGate(table=..., presentations=...)`), the seam only tests
use. Its owner feature is a registered one that is Off by default, borrowed so the setting
turns it on; nothing else reads that feature here.

A Managed Agents chat's credential is the rig's with `no_confirmation_surface` off, as the
verifier sets it for a Managed Agents session; OpenAI's and Gemini's are the rig's own (a
provider turn's), the same claim on both providers.
"""

from __future__ import annotations

import ast
import datetime as dt
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.host_call_gate import MISMATCH_TEXT, HostCallGate
from daimon.adapters.mcp.middleware.mcp_identity import IdentityMiddleware
from daimon.core import host_calls
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.continuity.wakes import WakeBell
from daimon.core.described.facts import Today
from daimon.core.described.presentation import Presentation
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl
from daimon.core.features.model_input import SessionToolset
from daimon.core.session_compat import (
    MaCapabilities,
    ReplaceToolsAndMcpServers,
    UpdateInPlace,
    decide_session_compatibility,
)
from daimon.core.session_snapshot import MaTool, SessionSnapshot, hash_tools, session_tools
from daimon.core.stores.domain import Role
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ToolCall,
    ToolSafetyPolicy,
    has_confirmation_gate,
    session_tools_for_policy,
)
from daimon.core.turn.approvals import interactive_decider
from daimon.testing.ma_models import ma_agent
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy import text

from . import test_host_call_gate
from .test_host_call_gate import (
    _CHANNEL,
    _MA_AGENT,
    _MESSAGE,
    _THREAD,
    _URL,
    _USER,
    Rig,
    _call,
    _card,
    _cards,
    _credential,
    _in_turn,
    _none,
    _origin_id,
    _revoked,
    _runner,
    _set_rule,
    _settings,
    _through_server,
    _token_revoked,
)

rig = test_host_call_gate.rig
"""The gate tests' fixture, shared by name."""

TOOL = "share_made_up"
OWNER = "require_routine_destination"
"""The made-up tool's owner feature: registered, Off by default, set here through settings."""
ARGS: dict[str, Any] = {"file": "q3.csv", "to": "partner@example.org"}
AFTER = "Shared on the card. Tell the person who now has the file."
TITLE = "Share q3.csv with partner@example.org?"
LINES = ("It leaves the company.", "To: partner@example.org", "File: q3.csv")
WAITING = host_calls.waiting_text("the person who asked")
REPO = Path(__file__).resolve().parents[4]

Provider = Literal["managed_agents", "openai", "gemini"]


def _send(code: str, destination: Literal["recipients", "target"]) -> OpDecl:
    return OpDecl("send", code, NOT_UNDOABLE, destination=destination)


def _pick(arguments: Args) -> str:
    return "inside" if arguments.get("to") == "inside" else "outside"


def _made_up(*, revision: int = 1, pick: Any = _pick) -> Described:
    return Described(
        tool=ToolDecl(TOOL, "Share a file.", _send("share_out", "recipients")),
        family="made_up",
        today=Today(),
        owner_feature=OWNER,
        parts=(
            Part("inside", _send("share_in", "target"), rule="owner"),
            Part("outside", _send("share_out", "recipients"), rule="owner"),
        ),
        pick=pick,
        revision=revision,
    )


TABLE: Mapping[str, Described] = {TOOL: _made_up()}


def _title(arguments: Args) -> str:
    return f"Share {arguments.get('file')} with {arguments.get('to')}?"


def _lines(arguments: Args) -> tuple[str, ...]:
    return (
        "It leaves the company.",
        f"To: {arguments.get('to')}",
        f"File: {arguments.get('file')}",
    )


PRESENTATIONS: Mapping[tuple[str, str | None], Presentation] = {
    (TOOL, "outside"): Presentation(title=_title, lines=_lines, after=AFTER),
}


def _gate(
    rig: Rig,
    *,
    owner: bool = True,
    table: Mapping[str, Described] = TABLE,
    policy: ToolSafetyPolicy | None = None,
    client: object = None,
    **features: str,
) -> HostCallGate:
    """Attach a gate deciding the made-up tool, with its owner feature on or off."""
    settings = _settings(**({OWNER: "on"} if owner else {}), **features)
    if policy is not None:
        settings = settings.model_copy(update={"tool_safety": policy})
    runtime = SimpleNamespace(session_factory=rig.sessions, settings=settings, client=client)
    gate = HostCallGate(
        runtime,  # pyright: ignore[reportArgumentType]
        public_url=_URL,
        table=table,
        presentations=PRESENTATIONS,
    )
    rig.extra = (TOOL,)
    rig.middleware.attach_host_call_gate(gate)
    return gate


def _middleware(rig: Rig, policy: ToolSafetyPolicy) -> None:
    """A middleware reading `policy`, as the server builds it."""
    rig.middleware = IdentityMiddleware(
        subject_resolver=_none,
        tenant_resolver=_none,
        role_resolver=_none,
        agent_id_resolver=_none,
        is_admin_resolver=_none,
        internal_resolver=_none,
        sessionmaker=rig.sessions,
        tool_safety=policy,
        public_url=_URL,
    )


def _as(rig: Rig, provider: Provider, **changes: Any) -> AuthIdentity:
    """The credential a chat turn on `provider` calls with."""
    if provider == "managed_agents":
        return rig.identity(no_confirmation_surface=False, **changes)
    return rig.identity(**changes)


async def _press(
    rig: Rig,
    card_id: uuid.UUID,
    *,
    clicker: str = _USER,
    action: host_calls.CallAction = "approve",
    table: Mapping[str, Described] = TABLE,
    queue_wake: bool = True,
    bell: WakeBell | None = None,
    **features: str,
) -> host_calls.CallPress | None:
    async def admin(_: str) -> bool:
        return True

    return await host_calls.press_host_call(
        sessionmaker=rig.sessions,
        settings=_settings(**features),
        platform="discord",
        tenant_id=rig.tenant_id,
        card_id=card_id,
        action=action,
        clicker=clicker,
        message_id=_MESSAGE,
        current_admin=admin,
        now=dt.datetime.now(dt.UTC),
        queue_wake=queue_wake,
        bell=bell,
        table=table,
        presentations=PRESENTATIONS,
    )


async def _approved(rig: Rig, provider: Provider = "managed_agents") -> HostCallCardRow:
    """Ask on `provider`, then press Approve as the requester."""
    _gate(rig)
    assert await _call(rig, _as(rig, provider), TOOL, ARGS) == WAITING
    card = await _card(rig)
    pressed = await _press(rig, card.id)
    assert pressed is not None and pressed.approved, pressed
    return card


async def _wakes(rig: Rig) -> list[tuple[str, str | None]]:
    async with rig.sessions() as session:
        rows = await session.execute(
            text("select reason, requested_work from task_continuations where tenant_id = :t"),
            {"t": rig.tenant_id},
        )
        return [(row[0], row[1]) for row in rows]


def _posted_words(rig: Rig) -> tuple[str, tuple[str, ...]]:
    [posted] = rig.posted
    return getattr(posted, "headline", ""), tuple(getattr(posted, "facts", ()))


async def _origin(rig: Rig, grant: str, *, attended: bool) -> uuid.UUID:
    """Another live origin on `grant`, in the rig's thread."""
    now = dt.datetime.now(dt.UTC)
    async with rig.sessions.begin() as session:
        origin = await create_origin(
            session,
            tenant_id=rig.tenant_id,
            account_id=rig.account_id,
            platform="discord",
            parent_channel_id=_CHANNEL,
            thread_id=_THREAD,
            responder_ma_agent_id=_MA_AGENT,
            responder_name="Researcher",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=now + dt.timedelta(hours=1),
            now=now,
            sender_foreign=False,
            shared_channel=False,
            chat_session_id=grant,
            attended=attended,
        )
    return origin.id


# --- every path -----------------------------------------------------------------------------


async def test_a_managed_agents_chat_gets_one_stored_card(rig: Rig) -> None:
    """The call is recorded and carded in the thread, bound and in its authored words, and
    the tool does not run before the press."""
    _gate(rig)

    out = await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS)

    card = await _card(rig)
    assert out == WAITING, out
    assert (card.thread_id, card.channel_id, card.status) == (_THREAD, _CHANNEL, "pending")
    reference = card.reference
    assert {k: reference.get(k) for k in ("digest", "part", "revision", "rule")} == {
        "digest": 2,
        "part": "outside",
        "revision": 1,
        "rule": "owner",
    }
    assert "off_switch" in reference and reference["off_switch"] is None, "no off switch"
    assert _posted_words(rig) == (TITLE, LINES), "worded by its presentation"
    assert rig.ran == [], "nothing runs before the press"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_the_same_call_on_openai_and_gemini_gets_the_same_card(
    rig: Rig, provider: Provider
) -> None:
    """The same card as on Managed Agents, under today's off switch, and the press rings the
    process's bell so the wake runs at once."""

    class Bell(WakeBell):
        rings = 0

        def ring(self) -> None:
            type(self).rings += 1
            super().ring()

    _gate(rig)
    assert await _call(rig, _as(rig, provider), TOOL, ARGS) == WAITING
    card = await _card(rig)
    assert card.reference.get("digest") == 2 and "off_switch" not in card.reference
    assert _posted_words(rig) == (TITLE, LINES)

    pressed = await _press(rig, card.id, bell=Bell())

    assert pressed is not None and pressed.approved and Bell.rings == 1, "rung once"
    assert await _wakes(rig) == [("confirmed_call", AFTER)]


async def test_a_session_that_still_pauses_gets_one_card_not_two(rig: Rig) -> None:
    """A live Managed Agents session bound before the tool left its pause list still holds
    it on `always_ask`, read from the session itself: its own card was the person's yes, so
    the call runs and no stored card is made."""
    tools = [
        {
            "type": "mcp_toolset",
            "mcp_server_name": DAIMON_SERVER_NAME,
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [
                {"name": TOOL, "enabled": True, "permission_policy": {"type": "always_ask"}}
            ],
        }
    ]
    agent = ma_agent(id=_MA_AGENT, tenant_id=str(rig.tenant_id), tools=tools)
    live = ma_session(
        id="sess_paused",
        agent=agent,
        metadata={"daimon_tenant": str(rig.tenant_id), "daimon_account": str(rig.account_id)},
    ).model_dump(mode="json")
    async with rig.sessions.begin() as session:
        await create_thread_session(
            session,
            tenant_id=rig.tenant_id,
            platform="discord",
            thread_id=_THREAD,
            account_id=rig.account_id,
            ma_session_id="sess_paused",
            ma_agent_id=_MA_AGENT,
            channel_id=_CHANNEL,
        )

    def answer(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/sessions/sess_paused"):
            return httpx.Response(200, json=live)
        return httpx.Response(404, json={"type": "error", "error": {"type": "not_found_error"}})

    _gate(rig, client=build_stub_anthropic(answer))

    out = await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS)

    assert out == f"{TOOL} done", out
    assert await _cards(rig) == [] and rig.posted == [], "one card: the session's own"


async def test_a_persons_own_client_is_not_asked(rig: Rig) -> None:
    """Deliberate: a person's own MCP client or the CLI names no chat agent, so the server
    asks nobody, as today."""
    _gate(rig)
    own = _as(rig, "managed_agents", chat_agent_id=None, chat_session_id=None)

    assert await _call(rig, own, TOOL, ARGS) == f"{TOOL} done"
    assert await _cards(rig) == []


@pytest.mark.parametrize("provider", ["managed_agents", "openai"])
async def test_nobody_watching_keeps_todays_verdict(rig: Rig, provider: Provider) -> None:
    """Deliberate: a turn nobody watches (a routine, a step, the headless runner) gets
    today's verdict on each provider; the made-up tool acts today. A Managed Agents routine
    records no origin, which runs as today too."""
    _gate(rig)
    grant = f"grant-{uuid.uuid4()}"
    await _origin(rig, grant, attended=False)

    out = await _call(rig, _as(rig, provider, chat_session_id=grant), TOOL, ARGS)
    routine = await _call(
        rig, _as(rig, "managed_agents", chat_session_id=f"grant-{uuid.uuid4()}"), TOOL, ARGS
    )

    assert out == routine == f"{TOOL} done"
    assert await _cards(rig) == []


async def test_a_credential_with_no_conversation_keeps_todays_pause(rig: Rig) -> None:
    """Deliberate: a Managed Agents credential that names no conversation cannot be tied to
    a person, so the server does not ask and the session keeps the tool on its own pause
    list (`SessionToolset.for_grant`)."""
    _gate(rig)
    nameless = _as(rig, "managed_agents", chat_session_id=None)
    assert await _call(rig, nameless, TOOL, ARGS) == f"{TOOL} done", "the session's own card"
    assert await _cards(rig) == []

    toolset = SessionToolset(server_asked=frozenset({TOOL}))
    assert toolset.for_grant(None).server_asked == frozenset()
    assert toolset.for_grant("grant").server_asked == {TOOL}
    tools = [{"type": "mcp_toolset", "mcp_server_name": DAIMON_SERVER_NAME, "configs": []}]

    def paused(server_asked: frozenset[str]) -> bool:
        gated = session_tools_for_policy(
            ToolSafetyPolicy(enabled=True),
            tools,
            trusted_servers=frozenset({DAIMON_SERVER_NAME}),
            confirmed_tools=frozenset({TOOL}),
            server_asked=server_asked,
        )
        return has_confirmation_gate(gated or tools, tool_name=TOOL)

    assert paused(toolset.for_grant(None).server_asked), "no conversation: today's pause"
    assert not paused(toolset.for_grant("grant").server_asked), "the server's card asks"


async def test_two_attended_conversations_on_one_grant_refuse_without_running(rig: Rig) -> None:
    """Two live conversations a person watches share the grant, and the call names neither:
    nothing runs, no card is made, and the agent is told why as the tool's error. Named,
    the verified one is asked. With none live, or two nobody watches, it runs as today."""
    _gate(rig)
    second = await _origin(rig, rig.grant, attended=True)
    asker = _as(rig, "managed_agents")

    with pytest.raises(ToolError) as refused:
        await _call(rig, asker, TOOL, ARGS)
    assert str(refused.value) == host_calls.UNRESOLVED_TEXT
    assert rig.ran == [] and await _cards(rig) == []

    assert await _call(rig, asker, TOOL, {**ARGS, "origin_context_id": str(second)}) == WAITING
    card = await _card(rig)
    assert (card.origin_id, card.requester_platform_user_id) == (second, _USER)

    quiet = f"grant-{uuid.uuid4()}"
    for _ in range(2):
        await _origin(rig, quiet, attended=False)
    for grant in (quiet, f"grant-{uuid.uuid4()}"):
        out = await _call(rig, _as(rig, "managed_agents", chat_session_id=grant), TOOL, ARGS)
        assert out == f"{TOOL} done", grant


async def test_the_self_hosted_harness_asks_on_its_own_card(rig: Rig) -> None:
    """Deliberate: the self-hosted harness keeps its in-turn card, decided by the one
    decision, so the server does not ask it as well."""
    _gate(rig)
    harness = _as(rig, "managed_agents", anthropic_disabled=True)
    assert await _call(rig, harness, TOOL, ARGS) == f"{TOOL} done"
    assert await _cards(rig) == []

    asked: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(prompt)
        return "denied"

    decide = interactive_decider(
        ToolSafetyPolicy(enabled=True),
        requester_platform_user_id=_USER,
        confirm=confirm,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        owner_features=frozenset({OWNER}),
        table=TABLE,
    )
    call = ToolCall(tool_use_id="h", server_name=DAIMON_SERVER_NAME, tool_name=TOOL, input=ARGS)
    result = await decide(call)
    assert len(asked) == 1 and not result.allow, "its own card asks"


def test_leaving_a_tool_off_the_pause_list_updates_a_live_session_in_place() -> None:
    """A live session's tools hash moves when the tool leaves its pause list, so its next
    message updates it in place (deferred while it is busy); a pause meanwhile is answered
    by its own card (`test_a_session_that_still_pauses_gets_one_card_not_two`)."""
    agent = ma_agent(
        id=_MA_AGENT,
        mcp_servers=[{"name": DAIMON_SERVER_NAME, "url": f"{_URL}/mcp", "type": "url"}],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": DAIMON_SERVER_NAME,
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
        ],
    )

    def tools(toolset: SessionToolset) -> Sequence[MaTool]:
        return session_tools(
            agent,
            frozenset(),
            tool_safety=ToolSafetyPolicy(enabled=True),
            public_url=_URL,
            confirmed_tools=frozenset({TOOL}),
            toolset=toolset,
        )

    before = tools(SessionToolset())
    after = tools(SessionToolset(server_asked=frozenset({TOOL})))
    paused = [
        has_confirmation_gate([t.model_dump(mode="json") for t in got], tool_name=TOOL)
        for got in (before, after)
    ]
    assert paused == [True, False]

    def snapshot(tools_sha256: str) -> SessionSnapshot:
        return SessionSnapshot(
            ma_agent_id="agent_baseline",
            model_id="claude-sonnet-5",
            system_sha256="system-hash",
            skills_sha256="skills-hash",
            environment_id="env_baseline",
            repo_url="https://github.com/acme/data",
            repo_branch="main",
            memory_store_id="memstore_baseline",
            vault_id=None,
            tools_sha256=tools_sha256,
            mcp_servers_sha256="mcp-hash",
            env_sha256="env-hash",
            agent_version=3,
            agent_name="research-bot",
        )

    decision = decide_session_compatibility(
        recorded=snapshot(hash_tools(before)),
        desired=snapshot(hash_tools(after)),
        capabilities=MaCapabilities(),
        now=dt.datetime.now(dt.UTC),
    )
    assert isinstance(decision, UpdateInPlace), decision
    assert any(isinstance(op, ReplaceToolsAndMcpServers) for op in decision.ops)


# --- what an approval binds -----------------------------------------------------------------


async def test_a_card_made_before_the_rule_moved_runs_once(rig: Rig) -> None:
    """A version-1 card, asked before the feature went on (an agent rule asks), runs under
    the rule it was asked under: once, direct. With changed arguments it is not the
    approved call; nor through `call_tool`, under the production proxy, where the card
    stays approved."""
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    _middleware(rig, policy)
    rig.production_search = True
    _gate(rig, owner=False, policy=policy)
    await _set_rule(rig, TOOL, "ask", None)
    other = {**ARGS, "file": "q4.csv"}
    openai = _as(rig, "openai")
    assert await _call(rig, openai, TOOL, ARGS) == WAITING
    assert await _call(rig, openai, TOOL, other, proxy=True) == WAITING
    direct, proxied = await _cards(rig)
    assert "digest" not in direct.reference and "digest" not in proxied.reference, "version 1"

    _gate(rig, policy=policy)
    for card in (direct, proxied):
        pressed = await _press(rig, card.id)
        assert pressed is not None and pressed.approved, pressed

    assert await _call(rig, await _credential(rig, direct.id), TOOL, ARGS) == f"{TOOL} done"
    assert [name for name, _, _ in rig.ran] == [TOOL], "ran once"
    spent = await _credential(rig, proxied.id)
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, spent, TOOL, {**other, "file": "q5.csv"})
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, spent, TOOL, other, proxy=True)
    statuses = {card.id: card.status for card in await _cards(rig)}
    assert statuses == {direct.id: "applied", proxied.id: "approved"}
    assert len(rig.ran) == 1


async def test_a_version_two_card_never_falls_back(rig: Rig) -> None:
    """Changed arguments are not the approved call, and the card stays approved. Nor is the
    version-1 digest of the same call tried: a row holding it matches nothing."""
    card = await _approved(rig)
    identity = await _credential(rig, card.id)

    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, identity, TOOL, {**ARGS, "to": "else@example.org"})
    assert (await _card(rig)).status == "approved"

    version_one = host_calls.canonical_call_digest(
        route=host_calls.ROUTE_DAIMON,
        server=_URL,
        tool=TOOL,
        args=ARGS,
        executing_agent_id=rig.agent_id,
    )
    async with rig.sessions.begin() as session:
        await session.execute(
            text("update host_call_cards set args_digest = :d where id = :i"),
            {"d": version_one, "i": card.id},
        )
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, identity, TOOL, ARGS)
    assert rig.ran == [] and (await _card(rig)).status == "approved"


@pytest.mark.parametrize("change", ["revision", "part"])
async def test_a_change_between_press_and_run_fails_the_card(rig: Rig, change: str) -> None:
    """The description's revision moved, or its picker now answers another part, after the
    press: the wake spends the credential, fails the card with `CHANGED_TEXT` and tells the
    agent so in its result; the tool does not run."""
    await _approved(rig)
    changed = _made_up(revision=2) if change == "revision" else _made_up(pick=lambda _: "inside")
    _gate(rig, table={TOOL: changed})
    jtis: list[uuid.UUID] = []

    with _in_turn(await _origin_id(rig)):
        said = await host_calls.run_confirmed_calls(
            _runner(rig, call_tool=_through_server(rig, jtis))
        )

    card = await _card(rig)
    assert (card.status, card.outcome) == ("failed", host_calls.CHANGED_TEXT)
    assert host_calls.CHANGED_TEXT in said, said
    assert len(jtis) == 1 and await _token_revoked(rig, jtis[0]), "the credential is spent"
    assert rig.ran == [], "the tool did not run"


@pytest.mark.parametrize("safety", ["on", "off"])
@pytest.mark.parametrize("rule", ["none", "allow", "ask", "deny"])
@pytest.mark.parametrize("provider", ["managed_agents", "openai"])
async def test_an_owner_ask_is_fixed_under_every_agent_rule(
    rig: Rig, provider: Provider, rule: str, safety: str
) -> None:
    """Through the gate, the owner's ask stands under every stored agent rule: none, allow
    and ask each make one version-2 card in the authored words, and a deny refuses with
    main's refusal and no card. With tool safety off, rules are not read, so all four card."""
    on = safety == "on"
    policy = ToolSafetyPolicy(enabled=on, agent_rules=on)
    _middleware(rig, policy)
    _gate(rig, policy=policy)
    if rule != "none":
        stored: Literal["allow", "ask", "deny"] = (
            "allow" if rule == "allow" else "ask" if rule == "ask" else "deny"
        )
        await _set_rule(rig, TOOL, stored, None)

    if on and rule == "deny":
        with pytest.raises(ToolError, match="Refused: this agent's tool rule denies"):
            await _call(rig, _as(rig, provider), TOOL, ARGS)
        assert await _cards(rig) == [] and rig.ran == []
        return
    assert await _call(rig, _as(rig, provider), TOOL, ARGS) == WAITING
    card = await _card(rig)
    assert card.reference.get("digest") == 2 and card.reference.get("rule") == "owner"
    assert _posted_words(rig) == (TITLE, LINES)


async def test_an_owner_part_with_no_presentation_is_refused_without_a_card(rig: Rig) -> None:
    """No authored words, no card: the call is refused and nothing runs."""
    _gate(rig)
    rig.middleware.attach_host_call_gate(
        HostCallGate(
            SimpleNamespace(session_factory=rig.sessions, settings=_settings(**{OWNER: "on"})),  # pyright: ignore[reportArgumentType]
            public_url=_URL,
            table=TABLE,
            presentations={},
        )
    )

    with pytest.raises(ToolError, match=host_calls.REFUSED_TEXT):
        await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS)
    assert await _cards(rig) == [] and rig.ran == []


# --- the press ------------------------------------------------------------------------------


async def test_a_press_after_the_tool_changed_closes_the_card_and_runs_nothing(
    rig: Rig,
) -> None:
    _gate(rig)
    await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS)
    card = await _card(rig)

    pressed = await _press(rig, card.id, table={TOOL: _made_up(revision=2)})

    assert pressed == host_calls.CallPress(host_calls.CHANGED_TEXT, closed=True), pressed
    after = await _card(rig)
    assert (after.status, after.outcome) == ("cancelled", host_calls.CHANGED_TEXT)
    assert await _wakes(rig) == [] and rig.ran == []
    closed = host_calls.answered_call_card(host_calls.CHANGED_TEXT, approved=False)
    assert closed.headline == f"🛡️ {host_calls.CHANGED_TEXT}" and not closed.buttons


@pytest.mark.parametrize("provider", ["managed_agents", "openai", "gemini"])
async def test_the_wake_runs_the_approved_call_once_on_each_provider(
    rig: Rig, provider: Provider
) -> None:
    """The wake's prefix runs the approved call once, as `wake_prefix` builds it (here with
    the rig's transport for its HTTP one); a resend and a second wake run nothing."""
    card = await _approved(rig, provider)
    jtis: list[uuid.UUID] = []
    prefix = host_calls.confirmed_call_prefix(_runner(rig, call_tool=_through_server(rig, jtis)))

    with _in_turn(await _origin_id(rig)):
        first = await prefix()
        again = await prefix()
        later = await host_calls.run_confirmed_calls(
            _runner(rig, call_tool=_through_server(rig, jtis))
        )

    assert [(name, ran) for name, _, ran in rig.ran] == [(TOOL, card.id)], rig.ran
    assert f"{TOOL} done" in first and again == first and later == ""
    assert (await _card(rig)).status == "applied"


async def test_an_owner_card_wakes_with_its_own_words(rig: Rig) -> None:
    """A queued wake and the web app's own wake start with the presentation's `after`; a
    version-1 card's wake starts with `WAKE_SEED`, as today."""
    await _approved(rig)
    assert await _wakes(rig) == [("confirmed_call", AFTER)]

    await _call(rig, _as(rig, "managed_agents"), TOOL, {**ARGS, "file": "q4.csv"})
    web = next(card for card in await _cards(rig) if card.status == "pending")
    pressed = await _press(rig, web.id, queue_wake=False)
    assert pressed is not None and pressed.seed == AFTER, "the web app's wake"

    async with rig.sessions.begin() as session:
        await session.execute(
            text("update host_call_cards set reference = reference - 'digest' where id = :i"),
            {"i": web.id},
        )
        await session.execute(
            text("update host_call_cards set status = 'pending' where id = :i"), {"i": web.id}
        )
    pressed = await _press(rig, web.id, queue_wake=False)
    assert pressed is not None and pressed.seed == host_calls.WAKE_SEED, "a version-1 card"


async def test_a_press_by_someone_else_changes_nothing(rig: Rig) -> None:
    _gate(rig)
    await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS)
    card = await _card(rig)

    assert await _press(rig, card.id, clicker="someone-else") is None
    assert (await _card(rig)).status == "pending" and await _wakes(rig) == []


async def test_a_second_press_runs_nothing(rig: Rig) -> None:
    card = await _approved(rig)

    again = await _press(rig, card.id)
    deny = await _press(rig, card.id, action="deny")

    assert again is not None and again.closed and not again.approved, again
    assert deny is not None and not deny.approved, deny
    assert await _wakes(rig) == [("confirmed_call", AFTER)], "still one wake"


async def test_a_press_after_a_restart_approves_and_queues_the_wake(rig: Rig) -> None:
    """Nothing the press needs lives in the process: a fresh middleware and gate (a
    restarted bot and server) press and run from the database alone."""
    _gate(rig)
    await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS)
    card = await _card(rig)
    _middleware(rig, ToolSafetyPolicy())
    _gate(rig)

    pressed = await _press(rig, card.id)

    assert pressed is not None and pressed.approved
    assert await _wakes(rig) == [("confirmed_call", AFTER)]
    assert await _call(rig, await _credential(rig, card.id), TOOL, ARGS) == f"{TOOL} done"
    assert len(rig.ran) == 1


async def test_the_openai_and_gemini_switch_does_not_close_a_managed_agents_owner_card(
    rig: Rig,
) -> None:
    """With "Approve cards for OpenAI and Gemini" off, a Managed Agents chat is still asked
    and its card still pressed; an OpenAI ask is refused, as today."""
    _gate(rig, host_call_gate="off")
    assert await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS) == WAITING
    card = await _card(rig)

    pressed = await _press(rig, card.id, host_call_gate="off")

    assert pressed is not None and pressed.approved, pressed
    with pytest.raises(ToolError, match=host_calls.REFUSED_TEXT):
        await _call(rig, _as(rig, "openai"), TOOL, {**ARGS, "file": "q4.csv"})


async def test_an_approved_owner_card_after_an_operator_deny(rig: Rig) -> None:
    """At the stack's base the approved call still runs after the operator denies the tool:
    the run carries no deny check of its own. Once the stack is on main's deny fix, this
    asserts main's refusal and its text instead. Neither the gate nor the press reads the
    operator's deny list."""
    card = await _approved(rig)
    denied = ToolSafetyPolicy(denied=(f"{DAIMON_SERVER_NAME}/{TOOL}",))
    _gate(rig, policy=denied)

    assert await _call(rig, await _credential(rig, card.id), TOOL, ARGS) == f"{TOOL} done"
    assert (await _card(rig)).status == "applied"

    readers = [
        REPO / "packages/adapters/mcp/daimon/adapters/mcp/middleware/host_call_gate.py",
        REPO / "packages/core/daimon/core/host_calls.py",
    ]
    reads = [
        f"{path.name}:{node.lineno}"
        for path in readers
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Attribute) and node.attr == "denied"
    ]
    assert reads == []


async def test_a_spent_credential_is_revoked_once_the_card_is_run(rig: Rig) -> None:
    """The version-2 card's credential is spent by its one call, as version 1's."""
    card = await _approved(rig)
    identity = await _credential(rig, card.id)

    assert await _call(rig, identity, TOOL, ARGS) == f"{TOOL} done"

    assert await _revoked(rig, identity)
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, identity, TOOL, ARGS)
    assert len(rig.ran) == 1
