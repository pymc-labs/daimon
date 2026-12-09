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
import re
import uuid
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal

import httpx
import pytest
import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.host_call_gate import MISMATCH_TEXT, HostCallGate
from daimon.adapters.mcp.middleware.mcp_identity import IdentityMiddleware
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.core import host_calls
from daimon.core.config import McpSettings
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt, compute_card_skipped
from daimon.core.continuity.wakes import WakeBell
from daimon.core.described.asks import (
    HARNESS,
    HARNESS_TEXT,
    NEW_CONVERSATION_TEXT,
    NO_OWNER_ASKS,
    NO_TURN_TEXT,
    OWNER_RULE_TOOLS,
    owner_asks,
    owner_proxy_refusal,
    owner_tools_on,
)
from daimon.core.described.facts import Today
from daimon.core.described.presentation import Presentation
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl
from daimon.core.features.registry import FEATURES, Tier
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace, on_somewhere, resolve_features
from daimon.core.ids import TenantId
from daimon.core.posted_controls import PostedCard
from daimon.core.stores.domain import Role
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.core.tool_safety import (
    COMPUTE_APPROVAL_TOOLS,
    CONFIRMED_DAIMON_TOOLS,
    DAIMON_SERVER_NAME,
    OPERATOR_DENIAL_REASON,
    ToolCall,
    ToolSafetyPolicy,
    confirmation_gated_tools,
    operator_refusal,
)
from daimon.core.turn.approvals import chat_tool_confirmation
from daimon.core.turn.posture import PolicyApproval
from daimon.core.turn.selfhosted_deployment import host_tool_policy
from daimon.testing.ma_models import ma_agent
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import HttpUrl, SecretStr
from sqlalchemy import text

from . import test_host_call_gate
from .test_host_call_gate import (
    _CHANNEL,
    _MA_AGENT,
    _MESSAGE,
    _SECRET,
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
    presentations: Mapping[tuple[str, str | None], Presentation] = PRESENTATIONS,
    policy: ToolSafetyPolicy | None = None,
    client: object = None,
    **features: str,
) -> HostCallGate:
    """Attach a gate deciding the made-up tools in `table`, with the owner feature on or off."""
    settings = _settings(**({OWNER: "on"} if owner else {}), **features)
    if policy is not None:
        settings = settings.model_copy(update={"tool_safety": policy})
    runtime = SimpleNamespace(session_factory=rig.sessions, settings=settings, client=client)
    gate = HostCallGate(
        runtime,  # pyright: ignore[reportArgumentType]
        public_url=_URL,
        table=table,
        presentations=presentations,
    )
    rig.extra = tuple(table)
    rig.middleware.attach_host_call_gate(gate)
    return gate


async def _admin(_: object) -> bool:
    return True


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


async def _origin(rig: Rig, grant: str | None, *, attended: bool) -> uuid.UUID:
    """Another live origin on `grant` (None: a session that names no conversation), in the
    rig's thread."""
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


def _live_session(
    rig: Rig, state: str, *, session_id: str = "sess_live", tool: str = TOOL
) -> AsyncAnthropic:
    """The stub Managed Agents client of a live session in the rig's thread: `held` holds
    `tool` on `always_ask`, `open` lets it run, `unreadable` fails every read. Record it
    first (`_record_live`)."""

    def answer(request: httpx.Request) -> httpx.Response:
        if state == "unreadable" or not request.url.path.endswith(f"/sessions/{session_id}"):
            return httpx.Response(500, json={"type": "error", "error": {"type": "api_error"}})
        policy = "always_ask" if state == "held" else "always_allow"
        tools = [
            {
                "type": "mcp_toolset",
                "mcp_server_name": DAIMON_SERVER_NAME,
                "default_config": {
                    "enabled": True,
                    "permission_policy": {"type": "always_allow"},
                },
                "configs": [{"name": tool, "enabled": True, "permission_policy": {"type": policy}}],
            }
        ]
        agent = ma_agent(id=_MA_AGENT, tenant_id=str(rig.tenant_id), tools=tools)
        metadata = {"daimon_tenant": str(rig.tenant_id), "daimon_account": str(rig.account_id)}
        live = ma_session(id=session_id, agent=agent, metadata=metadata)
        return httpx.Response(200, json=live.model_dump(mode="json"))

    return build_stub_anthropic(answer)


async def _record_live(rig: Rig, session_id: str = "sess_live") -> None:
    async with rig.sessions.begin() as session:
        await create_thread_session(
            session,
            tenant_id=rig.tenant_id,
            platform="discord",
            thread_id=_THREAD,
            account_id=rig.account_id,
            ma_session_id=session_id,
            ma_agent_id=_MA_AGENT,
            channel_id=_CHANNEL,
        )


async def _in_turn_decider(
    owner_features: frozenset[str],
    *,
    safety: bool = True,
    harness: bool = False,
    table: Mapping[str, Described] = TABLE,
    call: tuple[str, Mapping[str, object]] = (TOOL, ARGS),
) -> tuple[bool, list[ConfirmationPrompt]]:
    """What Daimon's in-turn decider does when the session pauses on `call` (the made-up
    tool's, by default), built as a chat turn builds it (`chat_tool_confirmation`; the
    harness's with provider permissions), with the owner features the reply started with
    and `table`: whether the call goes on to the server, and the cards it posted."""
    asked: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(prompt)
        return "approved"

    posture = chat_tool_confirmation(
        ToolSafetyPolicy(enabled=safety),
        requester_platform_user_id=_USER,
        confirm=confirm,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        confirmed_tools=frozenset({call[0]}),
        provider_permissions=harness,
        owner_features=owner_features,
        table=table,
    )
    assert isinstance(posture, PolicyApproval), posture
    name, args = call
    paused = ToolCall(
        tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=name, input=dict(args)
    )
    result = await posture.decide(paused)
    return result.allow, asked


_DIGEST = "a" * 64
#: Arguments each stub takes; the configuration cards show what they change.
_TODAYS_ARGS: dict[str, dict[str, Any]] = {
    "approve_reach": {"threads": 3, "places": 2, "people": 0, "where": "#general and #news"},
    "request_channel_pin": {
        "preview_digest": _DIGEST,
        "expected_revision": 0,
        "provider": "openai",
        "model": "gpt-5",
    },
    "request_provider_allowlist": {
        "preview_digest": _DIGEST,
        "expected_revision": "r1",
        "providers": ["openai", "gemini"],
    },
}

#: Each gated tool's card as the gate posts it: headline and facts, recorded before owner cards.
_RECORDED: dict[str, str] = {
    "add_server_skill": '🔧 Researcher wants to run add_server_skill\n```json\n{\n  "skill": "x"\n}\n```',
    "add_skill": '🔧 Researcher wants to run add_skill\n```json\n{\n  "content_hash": "x"\n}\n```',
    "approve_reach": 'Open 3 threads in #general and #news?\n```json\n{\n  "people": 0,\n  "places": 2,\n  "threads": 3,\n  "where": "#general and #news"\n}\n```',
    "approve_server_skill_update": '🔧 Researcher wants to run approve_server_skill_update\n```json\n{\n  "skill_id": "x"\n}\n```',
    "change_setting": "🔧 Researcher wants to run change_setting\n```json\n{}\n```",
    "change_workspace_settings": "🔧 Researcher wants to run change_workspace_settings\n```json\n{}\n```",
    "compute_extend_session": '🔧 Researcher wants to run compute_extend_session\n```json\n{\n  "hours": "x"\n}\n```',
    "compute_launch_session": '🔧 Researcher wants to run compute_launch_session\n```json\n{\n  "template": "x"\n}\n```',
    "create_attachment_upload_url": "🔧 Researcher wants to run create_attachment_upload_url\n```json\n{}\n```",
    "create_notebook_upload_url": "🔧 Researcher wants to run create_notebook_upload_url\n```json\n{}\n```",
    "create_watch": '🔧 Researcher wants to run create_watch\n```json\n{\n  "source": "x"\n}\n```',
    "delete_allowance": '🔧 Researcher wants to run delete_allowance\n```json\n{\n  "allowance_id": "x"\n}\n```',
    "delete_post": '🔧 Researcher wants to run delete_post\n```json\n{\n  "message": "x"\n}\n```',
    "lead_intake_resolve": '🔧 Researcher wants to run lead_intake_resolve\n```json\n{\n  "resolution": "x"\n}\n```',
    "microsoft_send": '🔧 Researcher wants to run microsoft_send\n```json\n{\n  "action": "x"\n}\n```',
    "microsoft_write": '🔧 Researcher wants to run microsoft_write\n```json\n{\n  "method": "x"\n}\n```',
    "publish": "🔧 Researcher wants to run publish\n```json\n{}\n```",
    "publish_report": "🔧 Researcher wants to run publish_report\n```json\n{}\n```",
    "remove_my_data": '🔧 Researcher wants to run remove_my_data\n```json\n{\n  "kind": "x"\n}\n```',
    "request_agent_backend_switch": '🔧 Researcher wants to run request_agent_backend_switch\n```json\n{\n  "expected_revision": "x"\n}\n```',
    "request_channel_pin": '🔧 Researcher wants to run request_channel_pin\n```json\n{\n  "expected_revision": 0,\n  "model": "gpt-5",\n  "preview_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n  "provider": "openai"\n}\n```',
    "request_channel_pin_clear": '🔧 Researcher wants to run request_channel_pin_clear\n```json\n{\n  "preview_digest": "x"\n}\n```',
    "request_provider_allowlist": '🔧 Researcher wants to run request_provider_allowlist\n```json\n{\n  "expected_revision": "r1",\n  "preview_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n  "providers": [\n    "openai",\n    "gemini"\n  ]\n}\n```',
    "restore_library_skill_version": '🔧 Researcher wants to run restore_library_skill_version\n```json\n{\n  "skill_id": "x"\n}\n```',
    "resume_watch": '🔧 Researcher wants to run resume_watch\n```json\n{\n  "watch_id": "x"\n}\n```',
    "revert_agent": '🔧 Researcher wants to run revert_agent\n```json\n{\n  "agent_id": "x"\n}\n```',
    "revoke_web_link": '🔧 Researcher wants to run revoke_web_link\n```json\n{\n  "kind": "x"\n}\n```',
    "rotate_watch_key": '🔧 Researcher wants to run rotate_watch_key\n```json\n{\n  "watch_id": "x"\n}\n```',
    "set_agent_helpers": '🔧 Researcher wants to run set_agent_helpers\n```json\n{\n  "agent_id": "x"\n}\n```',
    "set_agent_owners": '🔧 Researcher wants to run set_agent_owners\n```json\n{\n  "agent_id": "x"\n}\n```',
    "set_agent_web_access": '🔧 Researcher wants to run set_agent_web_access\n```json\n{\n  "agent_id": "x"\n}\n```',
    "set_thread_model": '🔧 Researcher wants to run set_thread_model\n```json\n{\n  "revision": "x"\n}\n```',
    "start_long_job": '🔧 Researcher wants to run start_long_job\n```json\n{\n  "command": "x"\n}\n```',
    "update_watch": '🔧 Researcher wants to run update_watch\n```json\n{\n  "expected_revision": "x"\n}\n```',
    "update_web_person": '🔧 Researcher wants to run update_web_person\n```json\n{\n  "person_id": "x"\n}\n```',
}


async def test_todays_cards_keep_todays_words(rig: Rig) -> None:
    """Every tool on today's rule that asks, asked through the gate, posts the card recorded for it:
    its headline, its arguments as a JSON block (the providers and the model a switch card
    approves included), main's footer, and Approve and Deny."""
    gated = confirmation_gated_tools()
    ran: list[str] = []
    rig.extra = tuple(sorted(gated - {"delete_allowance", "revoke_web_link", "approve_reach"}))
    settings = _settings()
    policy = settings.tool_safety.model_copy(update={"enabled": True})
    runtime = SimpleNamespace(
        session_factory=rig.sessions, settings=settings.model_copy(update={"tool_safety": policy})
    )
    rig.middleware.attach_host_call_gate(HostCallGate(runtime, public_url=_URL))  # pyright: ignore[reportArgumentType]
    seen: dict[str, str] = {}
    for name in sorted(gated):
        field = CONFIRMED_DAIMON_TOOLS.get(name)
        args = _TODAYS_ARGS.get(name, {} if field is None else {field: "x"})
        rig.posted.clear()
        # One conversation holds only a few open cards: each tool asks in its own.
        grant = f"grant-{name}"
        await _origin(rig, grant, attended=True)
        out = await _call(rig, rig.identity(chat_session_id=grant), name, args)
        if out != WAITING:
            ran.append(name)
            continue
        [card] = rig.posted
        assert isinstance(card, PostedCard), card
        seen[name] = "\n".join((card.headline, *card.facts))
        assert card.footer == host_calls.FOOTER, name
        assert [button.label for button in card.buttons] == ["Approve", "Deny"], name

    assert seen == _RECORDED
    # A setter this caller may use runs as Claude's decider runs it
    # (`test_each_gated_tool_asks_and_runs_as_on_claude`): it has no card to record.
    assert ran == ["set_routine_sandbox_tools"]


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


@pytest.mark.parametrize("state", ["held", "open", "unreadable"])
async def test_one_card_where_the_server_asks_whatever_the_session_says(
    rig: Rig, state: str
) -> None:
    """A session's pause is never a yes: whether its live session holds the tool, lets it
    run, or cannot be read, the call waits on one stored card and nothing runs. Daimon's
    in-turn decider, on a pause, posts no card of its own and hands the call on to the
    server, so an updated session's person sees one card."""
    await _record_live(rig)
    _gate(rig, client=_live_session(rig, state))

    out = await _call(rig, _as(rig, "managed_agents"), TOOL, ARGS)

    assert out == WAITING, out
    assert len(await _cards(rig)) == 1 and rig.ran == [], "one stored card, nothing ran"
    assert await _in_turn_decider(frozenset({OWNER})) == (True, []), "no in-turn card"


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
    records no origin: its credential carries its routine's signed grant, which proves
    nobody watches, so it runs as today too."""
    _gate(rig)
    grant = f"grant-{uuid.uuid4()}"
    await _origin(rig, grant, attended=False)

    out = await _call(rig, _as(rig, provider, chat_session_id=grant), TOOL, ARGS)
    fire = {"chat_session_id": f"grant-{uuid.uuid4()}", "routine_id": uuid.uuid4()}
    routine = await _call(rig, _as(rig, "managed_agents", **fire), TOOL, ARGS)

    assert out == routine == f"{TOOL} done"
    assert await _cards(rig) == []


async def test_a_credential_with_no_conversation_is_refused_with_its_next_step(
    rig: Rig,
) -> None:
    """A Managed Agents credential that names no conversation (a session bound before the
    server could tie a call to its conversation) gives the server no place it can trust:
    with the feature on, the call is refused as the tool's error, saying to start a new
    conversation, and nothing runs or is carded. Naming a request, its own or another
    conversation's, changes nothing. With the feature Off everywhere it runs as today."""
    _gate(rig)
    nameless = _as(rig, "managed_agents", chat_session_id=None)
    mine = await _origin(rig, None, attended=True)
    other = await _origin(rig, f"grant-{uuid.uuid4()}", attended=True)

    for args in (
        ARGS,
        {**ARGS, "origin_context_id": str(mine)},
        {**ARGS, "origin_context_id": str(other)},
    ):
        with pytest.raises(ToolError) as refused:
            await _call(rig, nameless, TOOL, args)
        assert str(refused.value) == NEW_CONVERSATION_TEXT
    assert rig.ran == [] and await _cards(rig) == [] and rig.posted == []

    _gate(rig, owner=False)
    assert await _call(rig, nameless, TOOL, ARGS) == f"{TOOL} done"


async def test_the_feature_on_only_for_the_thread_still_refuses(rig: Rig) -> None:
    """The server never reads the place a no-conversation credential's call names: a
    feature set On for one thread alone refuses the call, though the credential's own
    place reads it Off."""
    feature = "long_jobs"
    table = {TOOL: replace(_made_up(), owner_feature=feature)}
    gate = _gate(rig, owner=False, table=table)
    actor = FeatureActor(rig.tenant_id, None, "web", None, _admin)
    thread = FeaturePlace(rig.tenant_id, "discord", _CHANNEL, _THREAD, agent_id=_MA_AGENT)
    await change_feature(
        rig.sessions, _settings(), actor, key=feature, tier="thread", value="on", place=thread
    )
    nameless = _as(rig, "managed_agents", chat_session_id=None)
    assert not await gate.owner_rule_here(nameless, TOOL, ARGS), "its own place reads Off"

    with pytest.raises(ToolError) as refused:
        await _call(rig, nameless, TOOL, ARGS)

    assert str(refused.value) == NEW_CONVERSATION_TEXT
    assert rig.ran == [] and await _cards(rig) == []


async def test_two_attended_conversations_on_one_grant_refuse_without_running(rig: Rig) -> None:
    """Two live conversations a person watches share the grant, and the call names neither:
    nothing runs, no card is made, and the agent is told why as the tool's error. Named,
    the verified one is asked. With two nobody watches, it runs as today; with none live
    and nothing proving nobody watches, it is refused with its next step."""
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
    out = await _call(rig, _as(rig, "managed_agents", chat_session_id=quiet), TOOL, ARGS)
    assert out == f"{TOOL} done"
    with pytest.raises(ToolError) as refused:
        await _call(
            rig, _as(rig, "managed_agents", chat_session_id=f"grant-{uuid.uuid4()}"), TOOL, ARGS
        )
    assert str(refused.value) == NO_TURN_TEXT


async def test_a_feature_counts_where_it_can_be_on_in_the_workspace(rig: Rig) -> None:
    """What a refusal reads (`on_somewhere`): On for the workspace, or set On at any one
    place in it, counts; Off everywhere does not; nor does a feature that cannot apply on
    the backend asked about."""

    async def somewhere(key: str, backend: str | None = None) -> bool:
        return await on_somewhere(
            rig.sessions,
            _settings(),
            tenant_id=TenantId(rig.tenant_id),
            platform="discord",
            backend=backend,
            key=key,
        )

    assert not await somewhere("long_jobs"), "Off everywhere"
    actor = FeatureActor(rig.tenant_id, None, "web", None, _admin)
    thread = FeaturePlace(rig.tenant_id, "discord", _CHANNEL, _THREAD, agent_id=_MA_AGENT)
    await change_feature(
        rig.sessions, _settings(), actor, key="long_jobs", tier="thread", value="on", place=thread
    )
    assert await somewhere("long_jobs"), "On in one thread"
    assert await somewhere("mcp_briefing"), "On by default"
    assert not await somewhere("mcp_briefing", backend="openai"), "cannot apply there"


async def test_a_feature_off_for_the_workspace_by_its_dependency_still_refuses(
    rig: Rig,
) -> None:
    """The owner feature is On but depends on one that is Off for the workspace and On in
    one channel, where the owner feature is On too. Read at the workspace it is
    unavailable, yet a call in that channel is on the owner's rule: the call is refused,
    direct and through `call_tool`, with no card and nothing run."""
    feature, needed = "platform_skills", "tool.read"
    assert FEATURES[feature].depends_on == (needed,)
    _gate(rig, owner=False, table={TOOL: replace(_made_up(), owner_feature=feature)})
    actor = FeatureActor(rig.tenant_id, None, "web", None, _admin)
    settings: tuple[tuple[Tier, str, str | None], ...] = (
        ("workspace", "off", None),
        ("channel", "on", _CHANNEL),
    )
    for tier, value, channel in settings:
        place = FeaturePlace(rig.tenant_id, "discord", channel)
        await change_feature(
            rig.sessions, _settings(), actor, key=needed, tier=tier, value=value, place=place
        )
    here = FeaturePlace(rig.tenant_id, "discord", _CHANNEL, _THREAD, agent_id=_MA_AGENT)
    assert (await resolve_features(rig.sessions, _settings(), here)).get(feature).on

    for credential, words in (
        (_as(rig, "managed_agents", chat_session_id=None), NEW_CONVERSATION_TEXT),
        (_as(rig, "managed_agents", anthropic_disabled=True, chat_session_id=None), HARNESS_TEXT),
    ):
        for proxy in (False, True):
            with pytest.raises(ToolError) as refused:
                await _call(rig, credential, TOOL, ARGS, proxy=proxy)
            assert str(refused.value) == words
    assert rig.ran == [] and await _cards(rig) == []


@pytest.mark.parametrize(
    ("credential", "runs"),
    [
        ("routine_grant", True),
        ("step_grant", True),
        ("conversation_routine_grant", True),
        ("conversation_no_turn", False),
        ("harness_bound_nobody_watching", True),
        ("harness_bound_watched", False),
        ("harness_unbound", False),
        ("no_conversation", False),
    ],
)
async def test_only_a_call_proven_unwatched_skips_the_refusal(
    rig: Rig, credential: str, runs: bool
) -> None:
    """Where the server cannot ask, or finds no one to ask, a call goes on as today only
    when its credential proves nobody watches it: a routine's or a step's signed grant,
    or a grant naming live turns that each recorded nobody watching. A harness turn's
    credential naming no turn, a chat credential naming no conversation, and one naming
    a conversation with no live turn prove nothing, so they are refused, whoever
    watches."""
    _gate(rig)
    await _origin(rig, None, attended=False)
    bound = f"grant-{uuid.uuid4()}"
    await _origin(rig, bound, attended=credential == "harness_bound_watched")
    nameless = {"chat_session_id": None}
    harness = {"anthropic_disabled": True}
    idle = f"grant-{uuid.uuid4()}"  # names its conversation; no live turn on it
    changes: dict[str, Any] = {
        "routine_grant": {**nameless, "routine_id": uuid.uuid4()},
        "step_grant": {**harness, **nameless, "workflow_run_id": uuid.uuid4()},
        "harness_bound_nobody_watching": {**harness, "chat_session_id": bound},
        "harness_bound_watched": {**harness, "chat_session_id": bound},
        "harness_unbound": {**harness, **nameless},
        "no_conversation": nameless,
        "conversation_routine_grant": {"chat_session_id": idle, "routine_id": uuid.uuid4()},
        "conversation_no_turn": {"chat_session_id": idle},
    }[credential]

    if runs:
        assert await _call(rig, _as(rig, "managed_agents", **changes), TOOL, ARGS) == f"{TOOL} done"
    else:
        with pytest.raises(ToolError):
            await _call(rig, _as(rig, "managed_agents", **changes), TOOL, ARGS)
        assert rig.ran == []
    assert await _cards(rig) == []


@pytest.mark.parametrize("safety", [True, False], ids=["safety_on", "safety_off"])
async def test_the_self_hosted_harness_is_refused_with_its_next_step(
    rig: Rig, safety: bool
) -> None:
    """The harness's credential names no conversation, so the server cannot ask: with the
    feature on, the call is refused as the tool's error, saying it can't be done with this
    agent yet and an admin or an owner can help, and nothing runs or is carded. The harness's own policy is unchanged, and
    its in-turn decider posts no card, handing the call on to that refusal. Tool safety
    on or off."""
    _gate(rig, policy=ToolSafetyPolicy(enabled=safety))
    harness = _as(rig, "managed_agents", anthropic_disabled=True)
    on = owner_tools_on(frozenset({OWNER}), table=TABLE)
    asked = host_tool_policy(
        ToolSafetyPolicy(enabled=safety),
        (DAIMON_SERVER_NAME,),
        asks_before_publishing=False,
        rule_tools=frozenset(),
        owner=owner_asks(on, HARNESS),
    )
    assert asked == host_tool_policy(
        ToolSafetyPolicy(enabled=safety),
        (DAIMON_SERVER_NAME,),
        asks_before_publishing=False,
        rule_tools=frozenset(),
        owner=NO_OWNER_ASKS,
    ), "the harness policy is today's"
    assert await _in_turn_decider(frozenset({OWNER}), safety=safety, harness=True) == (True, [])

    with pytest.raises(ToolError) as refused:
        await _call(rig, harness, TOOL, ARGS)

    assert str(refused.value) == HARNESS_TEXT
    assert rig.ran == [] and await _cards(rig) == []


@pytest.mark.parametrize("path", ["conversation", "no_conversation", "harness"])
async def test_a_reply_started_before_the_feature_turned_on_never_runs_unasked(
    rig: Rig, path: str
) -> None:
    """A reply that started with the feature Off keeps that in its in-turn decider and
    the harness its policy, so neither holds the call. The server reads the feature as it
    is at the call: a credential naming its conversation waits on the stored card, the
    others are refused. Nothing runs."""
    assert await _in_turn_decider(frozenset()) == (True, []), "the reply let the call through"
    _gate(rig)
    credential = {
        "conversation": _as(rig, "managed_agents"),
        "no_conversation": _as(rig, "managed_agents", chat_session_id=None),
        "harness": _as(rig, "managed_agents", anthropic_disabled=True),
    }[path]

    if path == "conversation":
        assert await _call(rig, credential, TOOL, ARGS) == WAITING
        assert len(await _cards(rig)) == 1
    else:
        with pytest.raises(ToolError):
            await _call(rig, credential, TOOL, ARGS)
        assert await _cards(rig) == []
    assert rig.ran == []


async def test_a_proxied_owner_call_is_refused_and_the_tool_is_listed_by_name(rig: Rig) -> None:
    """Through `call_tool`, a call the owner's rule decides is refused: where the server
    asks, the agent is told to call it by its own name; elsewhere it gets its path's
    refusal. Nothing runs. Every tool with a part on the owner's rule is listed by name
    beside search, so the agent can."""
    _gate(rig)
    refusals = {
        owner_proxy_refusal(TOOL): _as(rig, "managed_agents"),
        NEW_CONVERSATION_TEXT: _as(rig, "managed_agents", chat_session_id=None),
        HARNESS_TEXT: _as(rig, "managed_agents", anthropic_disabled=True),
    }
    for told, credential in refusals.items():
        with pytest.raises(ToolError) as refused:
            await _call(rig, credential, TOOL, ARGS, proxy=True)
        assert str(refused.value) == told
    assert rig.ran == [] and await _cards(rig) == []

    every = frozenset(key for d in TABLE.values() if (key := d.owner_feature))
    assert owner_tools_on(every, table=TABLE).tools == {TOOL}, "made up: listed by name"
    transform = AgentChatAwareBM25SearchTransform()
    assert transform._always_visible >= OWNER_RULE_TOOLS  # pyright: ignore[reportPrivateUsage]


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


async def test_an_approval_skip_setting_does_not_skip_an_owner_ask(rig: Rig) -> None:
    """The owner's ask is fixed: no approval setting skips it. A made-up owner tool under
    a name the cloud computer approval setting covers, that setting at skip, an attended
    Managed Agents chat and no live session pausing on it: one card, and nothing runs."""
    name = next(iter(sorted(COMPUTE_APPROVAL_TOOLS)))
    described = replace(_made_up(), tool=replace(_made_up().tool, name=name))
    worded: dict[tuple[str, str | None], Presentation] = {
        (name, "outside"): Presentation(title=_title, lines=_lines, after=AFTER)
    }
    _gate(rig, table={name: described}, presentations=worded)
    actor = FeatureActor(rig.tenant_id, None, "web", None, _admin)
    place = FeaturePlace(rig.tenant_id, "discord", None, agent_id=_MA_AGENT)
    await change_feature(
        rig.sessions,
        _settings(),
        actor,
        key="compute_approval",
        tier="workspace",
        value="skip",
        place=place,
    )
    assert await compute_card_skipped(rig.sessions, rig.tenant_id, _MA_AGENT, "discord")

    out = await _call(rig, _as(rig, "managed_agents"), name, ARGS)

    assert out == WAITING, out
    assert [card.tool_name for card in await _cards(rig)] == [name]
    assert rig.ran == [], "the tool body did not run"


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
    """The wake's prefix runs the approved call once: `wake_prefix`'s own runner
    (`wake_runner`, from the deployment's MCP settings and the wake's thread and agent), its
    HTTP leg swapped for the rig's server, since the wake calls a public address. A resend
    and a second wake run nothing."""
    card = await _approved(rig, provider)
    jtis: list[uuid.UUID] = []
    mcp = McpSettings(jwt_secret=SecretStr(_SECRET), public_url=HttpUrl(_URL))
    runner = host_calls.wake_runner(
        rig.sessions,
        mcp,
        tenant_id=rig.tenant_id,
        platform="discord",
        thread_id=_THREAD,
        target_ma_agent_id=_MA_AGENT,
    )
    assert runner is not None
    runner = replace(runner, call_tool=_through_server(rig, jtis))
    prefix = host_calls.confirmed_call_prefix(runner, host_calls.WAKE_SEED)

    message = host_calls.wake_message(host_calls.WAKE_SEED, prefix)
    with _in_turn(await _origin_id(rig)):
        first = await prefix(message)
        again = await prefix(message)
        later = await host_calls.run_confirmed_calls(runner)

    assert [(name, ran) for name, _, ran in rig.ran] == [(TOOL, card.id)], rig.ran
    assert f"{TOOL} done" in first and again == first and later == ""
    assert (await _card(rig)).status == "applied"


async def test_an_owner_card_wakes_with_its_own_words(rig: Rig) -> None:
    """The wake a press queues stores the presentation's `after` as its requested work; a
    version-1 card's wake stores `WAKE_SEED`, as today. The web app's own wake is
    `test_an_approved_notebook_cards_wake_sends_its_result_then_its_words` in the web
    tests."""
    await _approved(rig)
    assert await _wakes(rig) == [("confirmed_call", AFTER)]

    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    _middleware(rig, policy)
    _gate(rig, owner=False, policy=policy)
    await _set_rule(rig, TOOL, "ask", None)
    assert await _call(rig, _as(rig, "openai"), TOOL, {**ARGS, "file": "q4.csv"}) == WAITING
    old = next(card for card in await _cards(rig) if card.status == "pending")
    assert "digest" not in old.reference, "version 1"
    pressed = await _press(rig, old.id)

    assert pressed is not None and pressed.approved, pressed
    assert sorted(await _wakes(rig)) == sorted(
        [("confirmed_call", AFTER), ("confirmed_call", host_calls.WAKE_SEED)]
    )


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
    """The approved call does not run after the operator denies the tool: main's deny refuses
    it with main's words and reason, and the card fails. Neither the gate nor the press reads
    the operator's deny list itself."""
    card = await _approved(rig)
    key = f"{DAIMON_SERVER_NAME}/{TOOL}"
    _gate(rig, policy=ToolSafetyPolicy(denied=(key,)))

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(ToolError, match=re.escape(operator_refusal(key))),
    ):
        await _call(rig, await _credential(rig, card.id), TOOL, ARGS)

    assert rig.ran == [], "nothing ran"
    assert (await _card(rig)).status == "failed"
    refused = [entry["reason"] for entry in logs if entry["event"] == "host_call.refused"]
    assert refused == [OPERATOR_DENIAL_REASON]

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
