"""Ask before publishing notebooks: the notebook family on the owner's rule, on every path.

On `test_host_call_gate`'s rig: real Postgres, the real gate, press and wake code, and an MCP
client in process, serving the real notebook and `publish` tools behind the production
search proxy. Minting an upload link calls no host, so the tools need only the notebook
host's settings. The feature is set for the deployment through those settings. `rig.ran`
records each call that reached a tool, so "nothing minted" is an empty record.

A fake model cannot prove what the agent says after an upload that works or one that
fails; the by-hand run does.

The file takes about 15 seconds on one worker, over the 5 a new file aims for: each of its
35 cases builds the rig's workspace on real Postgres, and the feature-off check makes 64
calls (every path by every call, against the table now and as it was).
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any

import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.middleware.host_call_gate import (
    MISMATCH_TEXT,
    HostCallGate,
    waiting_result,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.tools.notebook import register_notebook_tools
from daimon.adapters.mcp.tools.publish import register_publish_tools
from daimon.core import host_calls
from daimon.core.config import NotebookSettings, Settings
from daimon.core.confirmation import prompt_for_tool_call
from daimon.core.described.asks import (
    HARNESS_TEXT,
    NEW_CONVERSATION_TEXT,
    NO_TURN_TEXT,
    owner_proxy_refusal,
)
from daimon.core.described.presentation import (
    ATTACHMENT_AFTER,
    NOTEBOOK_AFTER,
    presentation_for,
)
from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE
from daimon.core.features.model_input import SESSION_KEYS, TOOLSET_KEYS, SessionToolset
from daimon.core.features.registry import FEATURES
from daimon.core.features.service import FeatureActor, change_feature, feature_refusal
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot, resolve_features
from daimon.core.posted_controls import PostedCard
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    SessionAsks,
    ToolCall,
    ToolSafetyPolicy,
    chat_session_tools,
    has_confirmation_gate,
    proxy_refusal,
)
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from mcp.types import CallToolRequestParams
from pydantic import HttpUrl, JsonValue, SecretStr, TypeAdapter, ValidationError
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
    _card,
    _cards,
    _credential,
    _in_turn,
    _origin_id,
    _runner,
    _settings,
    _token_revoked,
)
from .test_stored_card_every_provider import (
    WAITING,
    Provider,
    _admin,
    _as,
    _in_turn_decider,
    _live_session,
    _origin,
    _posted_words,
    _record_live,
    _wakes,
)

rig = test_host_call_gate.rig
"""The gate tests' fixture, shared by name."""

FEATURE = "notebook_approval"
NOTEBOOK_TOOL = "create_notebook_upload_url"
ATTACHMENT_TOOL = "create_attachment_upload_url"
NOTEBOOK: dict[str, Any] = {"slug": "q3-forecast"}
ATTACHMENT: dict[str, Any] = {"slug": "q3-forecast", "name": "posterior.nc"}
REPORT: dict[str, Any] = {
    "what": "report",
    "slug": "q3",
    "title": "Q3",
    "recipients": [{"name": "Ana", "label": "ana"}],
    "cap_usd": 1.0,
}

#: The four calls on the owner's rule, by the card they ask with.
ENTRIES: dict[str, tuple[str, dict[str, Any]]] = {
    "notebook": (NOTEBOOK_TOOL, NOTEBOOK),
    "attachment": (ATTACHMENT_TOOL, ATTACHMENT),
    "publish_notebook": ("publish", {"what": "notebook", **NOTEBOOK}),
    "publish_attachment": ("publish", {"what": "attachment", **ATTACHMENT}),
}
NOTEBOOK_CARD = (
    'Publish notebook "q3-forecast"?',
    (
        "Anyone with the link can open it.",
        "Notebook: q3-forecast",
        "Link expires: in 1 day",
        "Editable: No",
    ),
)
ATTACHMENT_CARD = (
    'Upload "posterior.nc" to notebook "q3-forecast"?',
    (
        "Anyone with the notebook's link can open this file.",
        "File: posterior.nc",
        "Notebook: q3-forecast",
    ),
)


def _is_notebook(entry: str) -> bool:
    return entry in ("notebook", "publish_notebook")


def _settings_with(**features: str) -> Settings:
    """The rig's settings, with the notebook host set up so the feature can be on."""
    host = NotebookSettings(host_url=HttpUrl("http://nb:8001"), admin_secret=SecretStr("s"))
    return _settings(**features).model_copy(update={"notebook": host})


def _gate(
    rig: Rig,
    *,
    on: bool = True,
    table: Mapping[str, Described] = TABLE,
    client: AsyncAnthropic | None = None,
) -> McpRuntime:
    """Attach a gate with the feature on or off for the deployment; the tools' runtime."""
    runtime = McpRuntime(
        session_factory=rig.sessions,
        client=client or AsyncAnthropic(api_key="test-key"),
        settings=_settings_with(**({FEATURE: "on"} if on else {})),
        deployment_default=DeploymentDefault(),
    )
    rig.middleware.attach_host_call_gate(HostCallGate(runtime, public_url=_URL, table=table))
    return runtime


class _Edge(Middleware):
    """The identity edge: seeds the caller, as `IdentityMiddleware` does, dispatches it, and
    records each call that reaches a tool."""

    def __init__(self, rig: Rig, identity: AuthIdentity) -> None:
        self._rig = rig
        self._identity = identity

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        if context.fastmcp_context is not None:
            await context.fastmcp_context.set_state("auth", self._identity, serializable=False)
        ran = self._rig.ran

        async def reached(context: MiddlewareContext) -> object:
            message = context.message
            if isinstance(message, CallToolRequestParams) and message.name != "call_tool":
                args = dict(message.arguments or {})
                ran.append((message.name, args, host_confirmed_call.get()))
            return await call_next(context)

        return await self._rig.middleware._dispatch_for_backend(  # pyright: ignore[reportPrivateUsage]
            context, reached, self._identity
        )


def _server(rig: Rig, runtime: McpRuntime, identity: AuthIdentity) -> FastMCP:
    server = FastMCP("test")
    register_notebook_tools(server, runtime)
    register_publish_tools(server, runtime)
    server.add_transform(AgentChatAwareBM25SearchTransform(max_results=5))
    server.add_middleware(_Edge(rig, identity))
    return server


async def _call(
    rig: Rig,
    runtime: McpRuntime,
    identity: AuthIdentity,
    name: str,
    args: Mapping[str, Any],
    *,
    proxy: bool = False,
) -> str:
    """Call `name` as `identity`, directly or through `call_tool`; the result text."""
    async with Client(_server(rig, runtime, identity)) as client:
        if proxy:
            result = await client.call_tool("call_tool", {"name": name, "arguments": dict(args)})
        else:
            result = await client.call_tool(name, dict(args))
    return "".join(getattr(part, "text", "") for part in result.content)


def _minted(rig: Rig) -> list[str]:
    return [name for name, _, _ in rig.ran]


async def _press(
    rig: Rig,
    card_id: uuid.UUID,
    *,
    clicker: str = _USER,
    action: host_calls.CallAction = "approve",
    queue_wake: bool = True,
    table: Mapping[str, Described] = TABLE,
) -> host_calls.CallPress | None:
    return await host_calls.press_host_call(
        sessionmaker=rig.sessions,
        settings=_settings_with(),
        platform="discord",
        tenant_id=rig.tenant_id,
        card_id=card_id,
        action=action,
        clicker=clicker,
        message_id=_MESSAGE,
        current_admin=_admin,
        now=dt.datetime.now(dt.UTC),
        queue_wake=queue_wake,
        table=table,
    )


async def _approved(
    rig: Rig, entry: str = "notebook", provider: Provider = "managed_agents"
) -> tuple[McpRuntime, HostCallCardRow]:
    """Ask on `provider` with the feature on, then press Approve as the requester."""
    runtime = _gate(rig)
    name, args = ENTRIES[entry]
    assert await _call(rig, runtime, _as(rig, provider), name, args) == WAITING
    card = await _card(rig)
    pressed = await _press(rig, card.id)
    assert pressed is not None and pressed.approved, pressed
    return runtime, card


def _through(rig: Rig, runtime: McpRuntime, jtis: list[uuid.UUID]) -> host_calls.CallTool:
    """The wake runner's transport, with the token's claims read as the identity edge would."""

    async def call(token: str, name: str, args: Mapping[str, object]) -> object:
        claims = pyjwt.decode(token, _SECRET, algorithms=["HS256"], options={"verify_exp": False})
        jti = uuid.UUID(claims["jti"])
        jtis.append(jti)
        identity = rig.identity(
            confirmed_call_id=uuid.UUID(claims["confirmed_call"]),
            chat_agent_id=uuid.UUID(claims["chat_agent_id"]),
            chat_session_id=claims["chat_session_id"],
            token_jti=jti,
            no_confirmation_surface=False,
        )
        async with Client(_server(rig, runtime, identity)) as client:
            return await client.call_tool(name, dict(args))

    return call


async def _wake(rig: Rig, runtime: McpRuntime) -> tuple[str, list[uuid.UUID]]:
    """The wake's prefix in the asking thread: what it tells the agent, and the credentials."""
    jtis: list[uuid.UUID] = []
    with _in_turn(await _origin_id(rig)):
        said = await host_calls.run_confirmed_calls(
            _runner(rig, call_tool=_through(rig, runtime, jtis))
        )
    return said, jtis


_ANSWER = TypeAdapter(dict[str, JsonValue])


def _shape(out: str) -> object:
    """A tool's answer without what differs on every mint: an upload link's keys and slug."""
    try:
        found = _ANSWER.validate_json(out)
    except ValidationError:
        return out
    return sorted(found), found.get("slug")


@dataclass(frozen=True, slots=True)
class _Outcome:
    """What one call did: its answer or refusal, the cards it stored and posted, and the
    tools it reached."""

    answer: tuple[str, object]
    stored: list[tuple[str, str, list[tuple[str, str]]]]
    posted: list[tuple[str, tuple[str, ...]]]
    minted: list[str]


async def _outcome(
    rig: Rig, runtime: McpRuntime, identity: AuthIdentity, name: str, args: Mapping[str, Any]
) -> _Outcome:
    """What one call does. The cards are cleared after, so the next call starts clean."""
    rig.posted.clear()
    rig.ran.clear()
    try:
        answer: tuple[str, object] = (
            "answered",
            _shape(await _call(rig, runtime, identity, name, args)),
        )
    except ToolError as err:
        answer = ("refused", str(err))
    stored = [
        (card.tool_name, card.status, sorted((k, repr(v)) for k, v in card.reference.items()))
        for card in await _cards(rig)
    ]
    posted = [_words(p) for p in rig.posted]
    async with rig.sessions.begin() as session:
        await session.execute(
            text("delete from host_call_cards where tenant_id = :t"), {"t": rig.tenant_id}
        )
    return _Outcome(answer, stored, posted, _minted(rig))


def _words(posted: object) -> tuple[str, tuple[str, ...]]:
    assert isinstance(posted, PostedCard), posted
    return posted.headline, tuple(posted.facts)


def _as_on_the_base(described: Described) -> Described:
    """`described` as it was before the family moved: every part on today's rule."""
    parts = tuple(replace(part, rule="today") for part in described.parts)
    return replace(described, rule="today", owner_feature=None, parts=parts)


BASE: Mapping[str, Described] = {
    **TABLE,
    **{name: _as_on_the_base(TABLE[name]) for name in (NOTEBOOK_TOOL, ATTACHMENT_TOOL, "publish")},
}
"""The table as it was before: the notebook family on today's rule."""


# --- every path ---------------------------------------------------------------------------


@pytest.mark.parametrize("entry", sorted(ENTRIES))
@pytest.mark.parametrize("provider", ["managed_agents", "openai", "gemini"])
async def test_a_notebook_publish_asks_once_on_every_provider(
    rig: Rig, provider: Provider, entry: str
) -> None:
    """With the feature on, publishing a notebook or a file in one, by either tool, makes one
    stored card bound to its part, worded as the in-turn card is; nothing is minted before
    the press, and Approve queues the wake with the words for what was asked."""
    runtime = _gate(rig)
    name, args = ENTRIES[entry]

    out = await _call(rig, runtime, _as(rig, provider), name, args)

    assert out == WAITING, out
    card = await _card(rig)
    part = args.get("what")
    assert {k: card.reference.get(k) for k in ("digest", "part", "rule")} == {
        "digest": 2,
        "part": part,
        "rule": "owner",
    }
    assert _posted_words(rig) == (NOTEBOOK_CARD if _is_notebook(entry) else ATTACHMENT_CARD)
    assert rig.ran == [], "nothing is minted before the press"
    pressed = await _press(rig, card.id)
    assert pressed is not None and pressed.approved
    after = NOTEBOOK_AFTER if _is_notebook(entry) else ATTACHMENT_AFTER
    assert await _wakes(rig) == [("confirmed_call", after)]


@pytest.mark.parametrize("state", ["held", "open", "unreadable"])
async def test_a_session_that_pauses_on_publish_gets_one_stored_card(rig: Rig, state: str) -> None:
    """`publish` stays on a Managed Agents session's pause list for its report part. A
    session's pause is never a yes: whether the live session holds `publish`, lets it run
    or cannot be read, a notebook through it waits on one stored card, and Daimon's
    in-turn decider, on the pause, posts no card and hands the call on. A report through
    the same pause still gets the in-turn card, as today."""
    await _record_live(rig)
    runtime = _gate(rig, client=_live_session(rig, state, tool="publish"))
    name, args = ENTRIES["publish_notebook"]

    out = await _call(rig, runtime, _as(rig, "managed_agents"), name, args)

    assert out == WAITING, out
    assert len(await _cards(rig)) == 1 and rig.ran == [], "one stored card, nothing minted"
    owner = frozenset({FEATURE})
    assert await _in_turn_decider(owner, table=TABLE, call=(name, args)) == (True, [])
    allowed, asked = await _in_turn_decider(owner, table=TABLE, call=("publish", REPORT))
    assert allowed and [prompt.title for prompt in asked] == ['Publish report "Q3"?']


async def test_a_report_publish_is_unchanged(rig: Rig) -> None:
    """A report through `publish` stays on today's rule: with the feature on, a Managed
    Agents chat and an OpenAI chat each do exactly what they do with it off."""
    for identity in (_as(rig, "managed_agents"), _as(rig, "openai")):
        on = await _outcome(rig, _gate(rig), identity, "publish", REPORT)
        off = await _outcome(rig, _gate(rig, on=False), identity, "publish", REPORT)
        assert on == off, identity
    openai = await _outcome(rig, _gate(rig), _as(rig, "openai"), "publish", REPORT)
    [(headline, _)] = openai.posted
    assert headline == "🔧 Researcher wants to run publish", "today's card"


async def test_a_persons_own_client_publishes_as_today(rig: Rig) -> None:
    """Deliberate: a person's own MCP client or the CLI names no chat agent: the person is
    the caller, so nobody else is asked, and the link is minted as with the feature off."""
    own = _as(rig, "managed_agents", chat_agent_id=None, chat_session_id=None)
    for entry in ("notebook", "attachment"):
        name, args = ENTRIES[entry]
        on = await _outcome(rig, _gate(rig), own, name, args)
        assert on == await _outcome(rig, _gate(rig, on=False), own, name, args)
        assert on.answer[0] == "answered" and on.stored == [] and on.minted == [name], on


async def test_nobody_watching_publishes_as_today(rig: Rig) -> None:
    """Deliberate: a turn nobody watches has nobody to ask, so it keeps today's verdict. A
    Managed Agents routine's or workflow step's credential carries its signed grant, and an
    agent key names no chat agent: each mints, as with the feature off. A grant whose live
    turns all recorded nobody watching mints too. An OpenAI or Gemini turn nobody watches
    is refused, as today."""
    quiet = f"grant-{uuid.uuid4()}"
    await _origin(rig, quiet, attended=False)
    minting = {
        "routine": _as(rig, "managed_agents", chat_session_id="r", routine_id=uuid.uuid4()),
        "step": _as(rig, "managed_agents", chat_session_id="s", workflow_run_id=uuid.uuid4()),
        "agent key": _as(
            rig, "managed_agents", chat_agent_id=None, chat_session_id=None, agent_id=uuid.uuid4()
        ),
        "unattended turn": _as(rig, "managed_agents", chat_session_id=quiet),
    }
    for path, identity in minting.items():
        on = await _outcome(rig, _gate(rig), identity, NOTEBOOK_TOOL, NOTEBOOK)
        assert on == await _outcome(rig, _gate(rig, on=False), identity, NOTEBOOK_TOOL, NOTEBOOK)
        assert on.minted == [NOTEBOOK_TOOL] and on.stored == [], (path, on)

    provider = _as(rig, "openai", chat_session_id=quiet)
    on = await _outcome(rig, _gate(rig), provider, NOTEBOOK_TOOL, NOTEBOOK)
    assert on == await _outcome(rig, _gate(rig, on=False), provider, NOTEBOOK_TOOL, NOTEBOOK)
    assert on.answer[0] == "refused" and on.minted == [] and on.stored == [], on


async def test_a_credential_with_no_conversation_never_publishes_unasked(rig: Rig) -> None:
    """A Managed Agents credential that names no conversation gives the server no place it
    can trust or person to ask: with the feature on, each of the four calls is refused as
    the tool's error, saying to start a new conversation, and nothing is minted or carded.
    With the feature off it mints, as today."""
    runtime = _gate(rig)
    nameless = _as(rig, "managed_agents", chat_session_id=None)
    for name, args in ENTRIES.values():
        with pytest.raises(ToolError) as refused:
            await _call(rig, runtime, nameless, name, args)
        assert str(refused.value) == NEW_CONVERSATION_TEXT
    assert rig.ran == [] and await _cards(rig) == [] and rig.posted == []

    assert await _call(rig, _gate(rig, on=False), nameless, NOTEBOOK_TOOL, NOTEBOOK)
    assert _minted(rig) == [NOTEBOOK_TOOL]


async def test_a_chat_reply_whose_turn_record_is_missing_never_publishes_unasked(
    rig: Rig,
) -> None:
    """A Managed Agents credential names its conversation, but no reply is live there and
    nothing signed proves nobody watches: an absent record proves nothing, so the call is
    refused with its next step, and nothing is minted or carded. The same call from a
    routine's signed grant mints, as today."""
    runtime = _gate(rig)
    idle = _as(rig, "managed_agents", chat_session_id=f"grant-{uuid.uuid4()}")

    for name, args in ENTRIES.values():
        with pytest.raises(ToolError) as refused:
            await _call(rig, runtime, idle, name, args)
        assert str(refused.value) == NO_TURN_TEXT
    assert rig.ran == [] and await _cards(rig) == []

    routine = replace(idle, routine_id=uuid.uuid4())
    assert await _call(rig, runtime, routine, NOTEBOOK_TOOL, NOTEBOOK)
    assert _minted(rig) == [NOTEBOOK_TOOL]


async def test_the_self_hosted_harness_cannot_have_it_on_and_keeps_its_own_card(
    rig: Rig,
) -> None:
    """Deliberate: the harness cannot ask on the server's card, so the feature is not
    available on its backend. Set On for the deployment it reads Off there, a person
    setting it for a self-hosted agent is told so in plain words, and the harness keeps
    today's approvals: its own in-turn card asks, and the call it lets through mints."""
    spec = FEATURES[FEATURE]
    assert spec.tiers_on("selfhosted") == ()
    runtime = _gate(rig)
    harness = FeaturePlace(
        rig.tenant_id, "discord", _CHANNEL, _THREAD, agent_id=_MA_AGENT, backend="selfhosted"
    )
    found = (await resolve_features(rig.sessions, runtime.settings, harness)).get(FEATURE)
    assert (found.on, found.unavailable) == (False, "backend")
    refused = feature_refusal(
        FEATURE, "agent", "on", locked=False, place=harness, settings=runtime.settings
    )
    assert refused is not None and str(refused) == (
        "Ask before publishing notebooks can't be set here for self-hosted agents, "
        "so nothing was changed."
    )

    credential = _as(rig, "managed_agents", anthropic_disabled=True)
    assert await _call(rig, runtime, credential, NOTEBOOK_TOOL, NOTEBOOK)
    assert _minted(rig) == [NOTEBOOK_TOOL] and await _cards(rig) == []


async def test_the_self_hosted_harness_is_refused_where_it_reads_on_in_doubt(rig: Rig) -> None:
    """A backstop: a harness credential whose place the server cannot read (no platform it
    knows) reads the feature On, as a doubt does, so the call is refused with its next
    step, and nothing is minted or carded."""
    runtime = _gate(rig)
    unreadable = _as(rig, "managed_agents", anthropic_disabled=True, platform=None)

    with pytest.raises(ToolError) as refused:
        await _call(rig, runtime, unreadable, NOTEBOOK_TOOL, NOTEBOOK)

    assert str(refused.value) == HARNESS_TEXT
    assert rig.ran == [] and await _cards(rig) == []


async def test_an_existing_session_moves_on_its_next_message(rig: Rig) -> None:
    """The feature changes a Managed Agents session's pause list, which the pipeline
    updates in place on the next message (`SESSION_KEYS`; the update itself is
    `test_session_preparation`'s). Off, the session pauses on all three tools, as today.
    On, it leaves the two older tools to the server's card, every part of which asks
    there, and keeps `publish` for its report part. A pause meanwhile, on a session not
    yet updated, hands the call on to one stored card
    (`test_a_session_that_pauses_on_publish_gets_one_stored_card`)."""
    assert FEATURES[FEATURE].binds == "session_mutable" and FEATURE in SESSION_KEYS
    settings = _settings_with()
    place = FeaturePlace(rig.tenant_id, "discord", _CHANNEL, _THREAD, agent_id=_MA_AGENT)

    async def paused() -> frozenset[str]:
        snapshot: FeatureSnapshot = await resolve_features(
            rig.sessions, settings, place, keys=TOOLSET_KEYS
        )
        toolset = SessionToolset.of(snapshot, {}).for_grant(rig.grant)
        asks = SessionAsks(asks_before_publishing=True, owner=toolset.owner_asks)
        tools: list[dict[str, object]] = [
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
        return frozenset(
            name
            for name in (NOTEBOOK_TOOL, ATTACHMENT_TOOL, "publish")
            if has_confirmation_gate(out, tool_name=name)
        )

    assert await paused() == {NOTEBOOK_TOOL, ATTACHMENT_TOOL, "publish"}
    actor = FeatureActor(rig.tenant_id, None, "web", None, _admin)
    workspace = FeaturePlace(rig.tenant_id, "discord", None, agent_id=_MA_AGENT)
    await change_feature(
        rig.sessions, settings, actor, key=FEATURE, tier="workspace", value="on", place=workspace
    )
    assert await paused() == {"publish"}
    assert await _in_turn_decider(
        frozenset({FEATURE}), table=TABLE, call=(NOTEBOOK_TOOL, NOTEBOOK)
    ) == (True, [])


async def test_two_attended_conversations_on_one_grant_refuse_without_running(rig: Rig) -> None:
    """Two live conversations a person watches share the grant and a notebook call names
    neither: nothing is minted, no card is made, and the agent is told why. Named, the
    verified one is asked. Through `call_tool` the call is refused by name, as today."""
    runtime = _gate(rig)
    second = await _origin(rig, rig.grant, attended=True)
    asker = _as(rig, "managed_agents")

    with pytest.raises(ToolError) as refused:
        await _call(rig, runtime, asker, NOTEBOOK_TOOL, NOTEBOOK)
    assert str(refused.value) == host_calls.UNRESOLVED_TEXT
    with pytest.raises(ToolError) as proxied:
        await _call(rig, runtime, asker, NOTEBOOK_TOOL, NOTEBOOK, proxy=True)
    assert str(proxied.value) == owner_proxy_refusal(NOTEBOOK_TOOL)
    assert rig.ran == [] and await _cards(rig) == []

    named = {**NOTEBOOK, "origin_context_id": str(second)}
    assert await _call(rig, runtime, asker, NOTEBOOK_TOOL, named) == WAITING
    card = await _card(rig)
    assert (card.origin_id, card.requester_platform_user_id) == (second, _USER)


def test_the_waiting_result_fits_the_tools_output_schema() -> None:
    """The notebook tools declare an output schema, and MCP refuses a result without
    structured content for one: the waiting words go there too where the schema takes them,
    and otherwise the result is marked as Daimon's own. A tool without a schema gets words."""
    words = host_calls.waiting_text("the person who asked")
    open_schema = {"type": "object", "properties": {"slug": {"type": "string"}}}
    closed = {**open_schema, "additionalProperties": False}

    assert waiting_result(open_schema).structured_content == {"waiting": words}
    assert waiting_result(closed).structured_content is None
    assert waiting_result(closed).meta == {"daimon_waiting_on_card": True}
    assert waiting_result(None).structured_content is None
    assert waiting_result(None).meta is None


# --- with the feature off ---------------------------------------------------------------------


async def test_feature_off_is_todays_behaviour(rig: Rig) -> None:
    """With the feature off, each of the four calls on every path answers, cards, words its
    card and mints exactly as with the table as it was before the family moved."""
    quiet = f"grant-{uuid.uuid4()}"
    await _origin(rig, quiet, attended=False)
    paths = {
        "managed agents chat": _as(rig, "managed_agents"),
        "no conversation": _as(rig, "managed_agents", chat_session_id=None),
        "self-hosted harness": _as(rig, "managed_agents", anthropic_disabled=True),
        "openai and gemini": _as(rig, "openai"),
        "own client": _as(rig, "managed_agents", chat_agent_id=None, chat_session_id=None),
        "routine": _as(rig, "managed_agents", chat_session_id="r", routine_id=uuid.uuid4()),
        "nobody watching, openai": _as(rig, "openai", chat_session_id=quiet),
        "no live turn": _as(rig, "managed_agents", chat_session_id=f"grant-{uuid.uuid4()}"),
    }
    seen: dict[str, _Outcome] = {}
    for path, identity in paths.items():
        for entry, (name, args) in ENTRIES.items():
            now = await _outcome(rig, _gate(rig, on=False), identity, name, args)
            before = await _outcome(rig, _gate(rig, on=False, table=BASE), identity, name, args)
            assert now == before, (path, entry)
            seen[f"{path}/{entry}"] = now
    assert seen["openai and gemini/notebook"].stored, "today's card, version 1"
    assert seen["managed agents chat/notebook"].minted == [NOTEBOOK_TOOL], "minted, as today"


# --- the card -------------------------------------------------------------------------------


def _in_turn_words(name: str, args: Mapping[str, Any]) -> tuple[str, tuple[str, ...]]:
    call = ToolCall(
        tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=name, input=dict(args)
    )
    prompt = prompt_for_tool_call(
        call, requester_platform_user_id=_USER, now=dt.datetime.now(dt.UTC)
    )
    assert prompt.consequence is not None
    return prompt.title, (prompt.consequence, *prompt.detail_lines)


def _stored_words(name: str, args: Mapping[str, Any]) -> tuple[str, tuple[str, ...]]:
    described = TABLE[name]
    part = described.picked(args)
    presentation = presentation_for(name, None if part is None else part.name)
    assert presentation is not None
    return presentation.title(args), presentation.lines(args)


async def test_the_notebook_card_words(rig: Rig) -> None:
    """The two cards, character for character, as posted with main's footer and Approve and
    Deny; their editable, permanent, N-day and no-name variants; and today's in-turn card
    gives the same lines for each, by either tool."""
    runtime = _gate(rig)
    assert await _call(rig, runtime, _as(rig, "managed_agents"), NOTEBOOK_TOOL, NOTEBOOK) == WAITING
    [posted] = rig.posted
    assert (getattr(posted, "headline", ""), tuple(getattr(posted, "facts", ()))) == NOTEBOOK_CARD
    assert getattr(posted, "footer", "") == "Only {requester} can approve. Expires {expires}."
    assert [b.label for b in getattr(posted, "buttons", ())] == ["Approve", "Deny"]

    cards: list[tuple[str, dict[str, Any], tuple[str, tuple[str, ...]]]] = [
        (NOTEBOOK_TOOL, NOTEBOOK, NOTEBOOK_CARD),
        (ATTACHMENT_TOOL, ATTACHMENT, ATTACHMENT_CARD),
        (
            NOTEBOOK_TOOL,
            {**NOTEBOOK, "editable": True},
            (
                'Publish notebook "q3-forecast"?',
                (
                    "Anyone with the link can open and edit it.",
                    "Notebook: q3-forecast",
                    "Link expires: in 1 day",
                    "Editable: Yes",
                ),
            ),
        ),
        (
            NOTEBOOK_TOOL,
            {**NOTEBOOK, "permanent": True},
            (NOTEBOOK_CARD[0], (*NOTEBOOK_CARD[1][:2], "Link expires: Never", "Editable: No")),
        ),
        (
            NOTEBOOK_TOOL,
            {**NOTEBOOK, "ttl_days": 7},
            (NOTEBOOK_CARD[0], (*NOTEBOOK_CARD[1][:2], "Link expires: in 7 days", "Editable: No")),
        ),
        (
            "publish",
            {"what": "notebook", **NOTEBOOK, "keep_days": 30},
            (NOTEBOOK_CARD[0], (*NOTEBOOK_CARD[1][:2], "Link expires: in 30 days", "Editable: No")),
        ),
        (
            NOTEBOOK_TOOL,
            {},
            (
                "Publish notebook?",
                (
                    "Anyone with the link can open it.",
                    "Notebook: New notebook",
                    "Link expires: in 1 day",
                    "Editable: No",
                ),
            ),
        ),
        ("publish", {"what": "attachment", **ATTACHMENT}, ATTACHMENT_CARD),
    ]
    for name, args, words in cards:
        assert _stored_words(name, args) == words, (name, args)
        assert _in_turn_words(name, args) == words, (name, args)


# --- after Approve --------------------------------------------------------------------------


@pytest.mark.parametrize("entry", ["notebook", "publish_attachment"])
async def test_the_press_runs_the_call_once_and_the_wake_has_its_result(
    rig: Rig, entry: str
) -> None:
    """After Approve, the wake's prefix runs the approved call once, with its one-call
    credential, which is then spent; the turn starts with the call's result, the upload
    link, then the words for what was published. The web app's press carries the same
    words for its own wake. A second wake runs nothing."""
    runtime, card = await _approved(rig, entry)
    after = NOTEBOOK_AFTER if _is_notebook(entry) else ATTACHMENT_AFTER
    assert await _wakes(rig) == [("confirmed_call", after)]

    said, jtis = await _wake(rig, runtime)
    again, _ = await _wake(rig, runtime)

    name, _ = ENTRIES[entry]
    assert [(ran, by) for ran, _, by in rig.ran] == [(name, card.id)]
    assert "upload_url" in said and "upload_expires_at" in said, said
    assert again == ""
    assert (await _card(rig)).status == "applied"
    assert len(jtis) == 1 and await _token_revoked(rig, jtis[0]), "the credential is spent"

    rig.ran.clear()
    web_card = (await _approved_on_the_web(rig, runtime, entry)).seed
    assert web_card == after, "the web app's own wake starts with the same words"


async def _approved_on_the_web(rig: Rig, runtime: McpRuntime, entry: str) -> host_calls.CallPress:
    """Ask again in a fresh conversation and press as the web app does: no queued wake."""
    grant = f"grant-{uuid.uuid4()}"
    await _origin(rig, grant, attended=True)
    name, args = ENTRIES[entry]
    out = await _call(rig, runtime, _as(rig, "managed_agents", chat_session_id=grant), name, args)
    assert out == WAITING, out
    pending = next(card for card in await _cards(rig) if card.status == "pending")
    pressed = await _press(rig, pending.id, queue_wake=False)
    assert pressed is not None and pressed.approved, pressed
    return pressed


async def test_a_failed_mint_wakes_with_its_error_and_the_same_words(rig: Rig) -> None:
    """The mint refuses (a lifetime past what the host keeps): the card is `failed`, and the
    turn starts with that error, then the same words, which say nothing was published."""
    runtime = _gate(rig)
    args = {**NOTEBOOK, "ttl_days": 400}
    assert await _call(rig, runtime, _as(rig, "managed_agents"), NOTEBOOK_TOOL, args) == WAITING
    card = await _card(rig)
    pressed = await _press(rig, card.id)
    assert pressed is not None and pressed.approved

    said, _ = await _wake(rig, runtime)

    failed = await _card(rig)
    assert failed.status == "failed" and "ttl_days" in (failed.outcome or ""), failed
    assert "ttl_days" in said, said
    assert await _wakes(rig) == [("confirmed_call", NOTEBOOK_AFTER)]


async def test_publishing_again_needs_a_new_card(rig: Rig) -> None:
    """After the approved call ran, the same call with the same arguments makes a new card
    and mints nothing; the spent credential is refused."""
    runtime, card = await _approved(rig)
    _, jtis = await _wake(rig, runtime)
    assert _minted(rig) == [NOTEBOOK_TOOL]

    assert await _call(rig, runtime, _as(rig, "managed_agents"), NOTEBOOK_TOOL, NOTEBOOK) == WAITING
    statuses = sorted(row.status for row in await _cards(rig))
    assert statuses == ["applied", "pending"] and _minted(rig) == [NOTEBOOK_TOOL]

    spent = rig.identity(
        confirmed_call_id=card.id, token_jti=jtis[0], no_confirmation_surface=False
    )
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, runtime, spent, NOTEBOOK_TOOL, NOTEBOOK)
    assert _minted(rig) == [NOTEBOOK_TOOL]


async def test_a_notebook_card_from_before_runs_once(rig: Rig) -> None:
    """An OpenAI card for a notebook made with the feature off (version 1), then the feature
    on, then pressed: it runs once; changed arguments are not the approved call. Through
    `call_tool`, under the production proxy, the tool is refused by name before and after
    the switch, and a confirmed credential there is not the approved call, leaving the card
    approved."""
    runtime = _gate(rig, on=False)
    openai = _as(rig, "openai")
    assert await _call(rig, runtime, openai, NOTEBOOK_TOOL, NOTEBOOK) == WAITING
    card = await _card(rig)
    assert "digest" not in card.reference, "version 1"
    by_name = proxy_refusal(NOTEBOOK_TOOL)
    with pytest.raises(ToolError) as before:
        await _call(rig, runtime, openai, NOTEBOOK_TOOL, NOTEBOOK, proxy=True)
    assert str(before.value) == by_name

    runtime = _gate(rig)
    with pytest.raises(ToolError) as after:
        await _call(rig, runtime, openai, NOTEBOOK_TOOL, NOTEBOOK, proxy=True)
    assert str(after.value) == by_name
    pressed = await _press(rig, card.id)
    assert pressed is not None and pressed.approved
    credential = await _credential(rig, card.id)

    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, runtime, credential, NOTEBOOK_TOOL, NOTEBOOK, proxy=True)
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, runtime, credential, NOTEBOOK_TOOL, {"slug": "q4-forecast"})
    assert (await _card(rig)).status == "approved" and rig.ran == []

    assert await _call(rig, runtime, credential, NOTEBOOK_TOOL, NOTEBOOK)
    assert [(name, by) for name, _, by in rig.ran] == [(NOTEBOOK_TOOL, card.id)], "ran once"
    assert (await _card(rig)).status == "applied"


async def test_a_notebook_card_whose_tool_changed_runs_nothing(rig: Rig) -> None:
    """A version-2 card whose description's revision moved: pressed after, it closes with
    `CHANGED_TEXT`; pressed before and then run, the run fails with `CHANGED_TEXT`. Nothing
    is minted either way."""
    changed = {**TABLE, NOTEBOOK_TOOL: replace(TABLE[NOTEBOOK_TOOL], revision=2)}
    runtime = _gate(rig)
    assert await _call(rig, runtime, _as(rig, "managed_agents"), NOTEBOOK_TOOL, NOTEBOOK) == WAITING
    asked = await _card(rig)
    closed = await _press(rig, asked.id, table=changed)
    assert closed == host_calls.CallPress(host_calls.CHANGED_TEXT, closed=True), closed

    grant = f"grant-{uuid.uuid4()}"
    await _origin(rig, grant, attended=True)
    other = _as(rig, "managed_agents", chat_session_id=grant)
    assert await _call(rig, runtime, other, NOTEBOOK_TOOL, NOTEBOOK) == WAITING
    pending = next(card for card in await _cards(rig) if card.status == "pending")
    pressed = await _press(rig, pending.id)
    assert pressed is not None and pressed.approved
    credential = await _credential(rig, pending.id)

    with pytest.raises(ToolError) as refused:
        await _call(rig, _gate(rig, table=changed), credential, NOTEBOOK_TOOL, NOTEBOOK)

    assert str(refused.value) == host_calls.CHANGED_TEXT
    statuses = {card.id: (card.status, card.outcome) for card in await _cards(rig)}
    assert statuses[pending.id] == ("failed", host_calls.CHANGED_TEXT)
    assert rig.ran == [], "nothing minted"


async def test_a_wrong_persons_press_changes_nothing(rig: Rig) -> None:
    runtime = _gate(rig)
    assert await _call(rig, runtime, _as(rig, "managed_agents"), NOTEBOOK_TOOL, NOTEBOOK) == WAITING
    card = await _card(rig)

    assert await _press(rig, card.id, clicker="someone-else") is None
    assert (await _card(rig)).status == "pending" and await _wakes(rig) == []
    assert rig.ran == []


async def test_a_second_press_runs_nothing(rig: Rig) -> None:
    _, card = await _approved(rig)

    again = await _press(rig, card.id)
    deny = await _press(rig, card.id, action="deny")

    assert again is not None and again.closed and not again.approved, again
    assert deny is not None and not deny.approved, deny
    assert await _wakes(rig) == [("confirmed_call", NOTEBOOK_AFTER)], "still one wake"
    assert rig.ran == []
