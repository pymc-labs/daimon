"""Whether a chat turn's session made one of daimon's tools wait for the person's Approve.

`add_skill` and the publish tools (`PUBLISH_TOOLS`) run on that card, never on
the model's word: MA runs a call held on `always_ask` only once the person
approves it, so a call from a verified origin whose live session holds the tool
there was approved.
"""

from __future__ import annotations

from collections.abc import Sequence
from itertools import product
from typing import Literal

import anthropic
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import card_satisfied
from daimon.adapters.mcp.resource_ports import mcp_scope, retrieve_session
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._conversation_calls import journal_calls
from daimon.core.agent_mcp_credentials import resolve_hidden_mcp_server_names
from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.channel_backend import backend_refusal_causes, backend_selection_enabled
from daimon.core.config import get_repo_memory_settings
from daimon.core.confirmation import (
    backend_switch_tools,
    compute_card_skipped,
    watch_card_skipped,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_PRIVATE_DM
from daimon.core.features.model_input import DEFAULT_TOOLSET, SessionToolset
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.features.toolset import place_toolset
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_personal_servers import visible_tools
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.relay_scope import without_identity_relays
from daimon.core.session_seal import is_private_conversation, session_facts
from daimon.core.session_snapshot import MaTool, hash_tools, session_tools, snapshot_has_skills
from daimon.core.stores.agent_daimon_tools import enabled_daimon_tools
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from daimon.core.stores.lead_intake import confirmation_tools
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.tool_safety import (
    CARDED_TOOLS,
    COMPUTE_APPROVAL_TOOLS,
    DAIMON_SERVER_NAME,
    DELETE_APPROVAL_TOOLS,
    LISTED_WITH_PROXY,
    PROVIDER_MOVE_TOOLS,
    REACH_APPROVAL_TOOLS,
    ROUTINE_APPROVABLE_TOOLS,
    WATCH_APPROVAL_TOOLS,
    WATCH_CONFIRMED_TOOLS,
    has_confirmation_gate,
    microsoft_send_tools,
)
from daimon.core.turn.approvals import daimon_rule_tools_for
from fastmcp.exceptions import ToolError
from mux.errors import ScopeViolation
from mux.profiles import MANAGED_AGENTS

_log = structlog.get_logger(__name__)

#: What a refusal says when the session can't show the card, such as one that started
#: before the card existed: only a new session carries it.
CARD_UNVERIFIED = (
    "This conversation cannot verify the confirmation card. "
    "Start a new conversation and ask again. Nothing changed."
)

CardGap = Literal[
    "no_origin",
    "no_live_session",
    "other_agents_session",
    "session_not_gated",
    "session_unreadable",
    "source_context_unavailable",
]
"""Why a call's session can't show the card: no verified chat origin; no live
session in the origin's thread for this caller; that session runs another
agent than the turn's responder; it does not hold the tool on `always_ask`;
MA could not be read."""


async def session_card_gap(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow | None,
    *,
    tool_name: str,
    require_public_context: bool = False,
    gated: bool = True,
) -> CardGap | None:
    """None when this call's session waits for the person's Approve, else why it does not.

    Read from the session itself: the verified origin's live session must run
    the origin's responder and hold `tool_name` on `always_ask`, as MA reports
    it or, failing that, as daimon recorded sending it (`_recorded_as_gated`).
    An `agent_chat` or unattended session has no origin, or an unattended one.
    `gated=False` checks only the session's place and responder, for a tool that
    asks nobody. A self-hosted harness's call is read from Daimon's journal instead
    (`_journal_gap`).
    """
    if origin is None:
        return "no_origin"
    if gated and card_satisfied(auth):
        # The person pressed Approve on Daimon's own card for exactly this call.
        return None
    if not origin.attended:
        # A provider turn nobody watches has an unattended origin; MA's has none.
        return "no_origin"
    if tool_name == "lead_intake_resolve" and (
        not auth.chat_session_id or origin.chat_session_id != auth.chat_session_id
    ):
        return "no_origin"
    if tool_name in WATCH_APPROVAL_TOOLS and await watch_card_skipped(
        runtime.session_factory, auth.tenant_id, origin.responder_ma_agent_id, origin.platform
    ):
        # The deployment's admin set this agent to make watches without the card.
        return None
    if tool_name in COMPUTE_APPROVAL_TOOLS and await compute_card_skipped(
        runtime.session_factory, auth.tenant_id, origin.responder_ma_agent_id, origin.platform
    ):
        # The admin set this agent to start and extend cloud computers without the card.
        return None
    if auth.anthropic_disabled:
        return await _journal_gap(
            runtime,
            auth,
            origin,
            tool_name=tool_name,
            require_public_context=require_public_context,
            gated=gated,
        )
    async with runtime.session_factory() as session:
        live = await get_live_thread_session(
            session,
            tenant_id=auth.tenant_id,
            platform=origin.platform,
            thread_id=origin.session_thread_id,
            account_id=auth.account_id,
        )
    if live is None:
        return "no_live_session"
    if tool_name == "lead_intake_resolve" and (
        live.effective_config is None
        or live.effective_config.chat_session_id != auth.chat_session_id
    ):
        return "no_live_session"
    try:
        ma_session = await retrieve_session(
            runtime.client, live.ma_session_id, scope=mcp_scope(auth)
        )
        if require_public_context:
            facts = session_facts(
                ma_session.metadata,
                owned=True,
                legacy_thread_id=origin.session_thread_id,
            )
            # A first mention in a channel creates its session before Discord opens
            # the thread, so that session is stamped with the channel alone. The
            # live row read above is keyed on this origin's thread, so the
            # session is this thread's own.
            opened_here = facts.thread is None and facts.channel == origin.parent_channel_id
            if (
                facts.private
                or facts.channel is None
                or (
                    (facts.channel, facts.thread)
                    != (origin.parent_channel_id, origin.session_thread_id)
                    and not opened_here
                )
            ):
                return "source_context_unavailable"
        if ma_session.agent.id != origin.responder_ma_agent_id:
            return "other_agents_session"
        if (
            not gated
            or has_confirmation_gate(
                [tool.model_dump(mode="json") for tool in ma_session.agent.tools],
                tool_name=tool_name,
            )
            or await _recorded_as_gated(
                runtime,
                auth,
                live,
                tool_name=tool_name,
                ma_agent_id=ma_session.agent.id,
                reported_tools_sha256=hash_tools(ma_session.agent.tools),
            )
        ):
            return None
        return "session_not_gated"
    except ScopeViolation:
        return "other_agents_session"
    except anthropic.APIError as exc:
        # Unreadable (a deleted session, an outage) is not evidence of a card.
        _log.warning(
            "session_gate.check_failed",
            tool=tool_name,
            ma_session_id=live.ma_session_id,
            error=str(exc),
            causes=backend_refusal_causes(exc),
        )
        return "session_unreadable"


async def _journal_gap(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    *,
    tool_name: str,
    require_public_context: bool,
    gated: bool,
) -> CardGap | None:
    """`session_card_gap` for a self-hosted harness's call, read from Daimon's journal.

    The harness call this request runs must be a call to `tool_name`, still running, with
    these arguments, that a person approved on Daimon's card (`journal_calls`). Nothing is
    asked of Anthropic.
    """
    try:
        record = await journal_calls(runtime, auth, origin)
    except ToolError:
        # The conversation runs another agent than the turn's responder.
        return "other_agents_session"
    if record is None:
        return "no_live_session"
    if require_public_context and (
        MA_METADATA_KEY_PRIVATE_DM in record.metadata
        or is_private_conversation(origin.parent_channel_id)
        or is_private_conversation(origin.session_thread_id)
    ):
        return "source_context_unavailable"
    if not gated or any(call.tool == tool_name and call.approved for call in record.calls):
        return None
    return "session_not_gated"


#: Gated by sessions bound after server skills reached chat. A bind from before holds
#: neither, yet it still proves every other card it gated.
_SERVER_SKILL_TOOLS = frozenset({"add_server_skill", "approve_server_skill_update"})
#: Gated by sessions bound after the skill imports and edits asked first.
_SKILL_IMPORT_TOOLS = frozenset(
    {"sync_skills", "save_agent_skill_files", "resync_agent_skills", "save_library_skill_files"}
)
_SELFHOSTED_MODELS_TOOL = "request_selfhosted_models"
_RETIRED_ALLOWLIST_TOOL = "request_provider_allowlist"  # its name before this release


#: What a bind may predate: the connection tools (hidden or gated), then the server skill
#: tools too, and, apart from those, the skill import tools. It proves only a call to some
#: other tool.
_NEWER_TOOLS = tuple(
    imports | older
    for imports in (frozenset[str](), _SKILL_IMPORT_TOOLS)
    for older in (
        frozenset[str](),
        CAPABILITY_TOOLS["connections"],
        CAPABILITY_TOOLS["connections"] | _SERVER_SKILL_TOOLS,
    )
)


def _without_configs(tools: Sequence[MaTool], names: frozenset[str]) -> list[MaTool]:
    """`tools` with Daimon's per-tool configs for `names` left out (an older template)."""
    return [
        tool.model_copy(update={"configs": [c for c in tool.configs or [] if c.name not in names]})
        if tool.type == "mcp_toolset" and tool.mcp_server_name == DAIMON_SERVER_NAME
        else tool
        for tool in tools
    ]


def _turned_off(tools: Sequence[MaTool], names: frozenset[str]) -> list[MaTool]:
    """`tools` with Daimon's per-tool configs for `names` turned off, still asking."""
    return [
        tool.model_copy(
            update={
                "configs": [
                    c.model_copy(update={"enabled": False}) if c.name in names else c
                    for c in tool.configs or []
                ]
            }
        )
        if tool.type == "mcp_toolset" and tool.mcp_server_name == DAIMON_SERVER_NAME
        else tool
        for tool in tools
    ]


async def _candidate_toolsets(
    runtime: McpRuntime, auth: AuthIdentity, live: ThreadSessionRow, agent: BetaManagedAgentsAgent
) -> list[SessionToolset]:
    """The default toolset and this place's, since a bind may predate a feature change."""
    toolset = await place_toolset(
        runtime.session_factory,
        runtime.settings,
        FeaturePlace.of(
            auth.tenant_id,
            live.platform,
            live.channel_id,
            live.thread_id,
            agent_id=agent.id,
            backend=MANAGED_AGENTS.provider,
        ),
        agent,
    )
    return [DEFAULT_TOOLSET] if toolset == DEFAULT_TOOLSET else [DEFAULT_TOOLSET, toolset]


async def _recorded_as_gated(
    runtime: McpRuntime,
    auth: AuthIdentity,
    live: ThreadSessionRow,
    *,
    tool_name: str,
    ma_agent_id: str,
    reported_tools_sha256: str,
) -> bool:
    """Whether the tools daimon recorded for `live` are gated ones, `tool_name` asking.

    Only for a session MA reports without its per-session overrides, i.e. with
    the agent's own tools (`reported_tools_sha256`): a report showing other
    tools, such as a session switched to `always_allow` out of band, is taken
    at its word. The bind records the hash of the tools it last sent the
    session; equal to the gated tools a session for this caller gets now
    (`session_tools`, asking before publishing or not), it is the server's own
    record of the card. An agent changed since that bind reads as not gated.

    Non-watch actions also recognize the pre-watch hash format, omitting only
    the newly added watch gates. The requested action must still ask in that
    exact recorded template. Watch enrollment never uses this compatibility path.
    A session bound before `update_watch` was gated proves every other card it
    gated, never an edit. Likewise one bound before `CARDED_TOOLS` proves the
    other cards, never a carded tool, and one bound before the connection tools, the
    server skill tools or the page tool were gated proves every card but theirs.
    """
    recorded = live.effective_config
    if recorded is None:
        return False
    agent = await retrieve_agent(
        runtime.client,
        ma_agent_id,
        scope=resource_scope(tenant_id=str(auth.tenant_id), account_id=str(auth.account_id)),
        records=runtime.session_factory,
    )
    public_url = runtime.settings.mcp.public_url
    # A contained room's session is bound without the signed-identity servers
    # (`Admission.agent`), so the same agent without them is the other recorded shape.
    stripped, names = without_identity_relays(
        agent, public_url=None if public_url is None else str(public_url)
    )
    for candidate in (agent, stripped) if names else (agent,):
        if await _recorded_as_gated_for(
            runtime,
            auth,
            live,
            candidate,
            tool_name=tool_name,
            reported_tools_sha256=reported_tools_sha256,
            reported_agent=agent,
        ):
            return True
    return False


async def _recorded_as_gated_for(
    runtime: McpRuntime,
    auth: AuthIdentity,
    live: ThreadSessionRow,
    agent: BetaManagedAgentsAgent,
    *,
    tool_name: str,
    reported_tools_sha256: str,
    reported_agent: BetaManagedAgentsAgent,
) -> bool:
    recorded = live.effective_config
    if recorded is None:
        return False
    public_url = runtime.settings.mcp.public_url
    hidden = await resolve_hidden_mcp_server_names(
        runtime.session_factory,
        tenant_id=auth.tenant_id,
        agent_id=derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=agent.id),
        account_id=auth.account_id,
        server_urls={server.name: server.url for server in agent.mcp_servers},
    )
    # MA reporting the agent's own tools means it left the overrides out.
    # `reported_agent` is the agent as MA holds it, with any identity servers.
    if reported_tools_sha256 not in {
        hash_tools(reported_agent.tools),
        hash_tools(agent.tools),
        hash_tools(visible_tools(agent, hidden)),
    }:
        return False
    toolsets = await _candidate_toolsets(runtime, auth, live, agent)
    # The bind may have been made with other rules than today's, so both the
    # current set and none are tried; neither matching reads as not gated.
    rule_tools = await daimon_rule_tools_for(
        runtime.session_factory,
        runtime.settings.tool_safety,
        tenant_id=auth.tenant_id,
        agent_id=agent.id,
    )
    selection = backend_selection_enabled(runtime.settings.turn)
    confirmed = (
        frozenset(CARDED_TOOLS)
        | frozenset(ROUTINE_APPROVABLE_TOOLS)
        | backend_switch_tools(enabled=selection)
        | microsoft_send_tools(
            enabled=runtime.settings.microsoft_accounts.configured,
            tool_safety_on=runtime.settings.tool_safety.enabled,
        )
    )
    # A bind sent while the retired chat channel switch was also gated holds
    # that one more gated tool; it still proves every card it gated.
    legacy = confirmed | ({"request_channel_backend_switch"} if selection else set[str]())
    before_config = confirmed - {
        "request_selfhosted_models",
        "request_channel_pin",
        "request_channel_pin_clear",
    }
    before_config_legacy = before_config | (
        {"request_channel_backend_switch"} if selection else set[str]()
    )
    before_pin_set = confirmed - {"request_channel_pin"}
    before_pin_clear = before_pin_set - {"request_channel_pin_clear"}
    candidates = (
        confirmed,
        legacy,
        before_config,
        before_config_legacy,
        before_pin_set,
        before_pin_clear,
    )
    # A bind from the release that called the self-hosted models tool
    # `request_provider_allowlist` holds that name gated instead. It still proves every
    # card it gated, but never this tool's, which it did not offer. Only a hash is tried:
    # the old name is neither offered nor served.
    candidates += tuple(
        (candidate - {_SELFHOSTED_MODELS_TOOL}) | {_RETIRED_ALLOWLIST_TOOL}
        for candidate in candidates
        if _SELFHOSTED_MODELS_TOOL in candidate
    )
    # A bind from before the approvable writes asked holds none of them gated; it proves
    # only a call to some other tool.
    approvable = frozenset(ROUTINE_APPROVABLE_TOOLS)
    if approvable and tool_name not in approvable:
        candidates += tuple(candidate - approvable for candidate in candidates)
    # A bind from before the thread pick asked holds only the agent switch gated, and one
    # from while provider moves applied at once holds neither; each still proves every
    # other card it gated.
    if selection:
        candidates += tuple(
            candidate - ungated
            for ungated in ({"set_thread_model"}, PROVIDER_MOVE_TOOLS)
            for candidate in candidates
        )
    listed_by_name = (
        enabled_daimon_tools([tool.model_dump(mode="json") for tool in agent.tools]) is not None
    )
    lead_tools = await confirmation_tools(runtime.session_factory, auth.tenant_id)
    # A bind made before the carded tools or the reach card holds neither gated, and
    # the two vary independently. Such a template proves only a call to some other
    # tool; no old hash can authorize a carded tool or a reach approval. The reach and
    # delete cards came in that order, so a bind holds both, the reach card alone, or
    # neither, and no older one authorizes a delete.
    carded = frozenset(CARDED_TOOLS)
    pre_carded_ok = tool_name not in carded
    # A session with skills keeps read on; one bound before that rule had it stripped.
    skill_variants = dict.fromkeys((snapshot_has_skills(recorded), False))
    every_turn = REACH_APPROVAL_TOOLS | DELETE_APPROVAL_TOOLS
    for confirmed_tools, pre_watch, pre_gates, pre_carded, newer in dict.fromkeys(
        (
            (candidate - carded if pre_carded else candidate)
            | lead_tools
            | watch_tools
            | reach_tools,
            not watch_tools,
            every_turn - reach_tools,
            pre_carded,
            newer,
        )
        for candidate in candidates
        for pre_carded in (False, True)
        if pre_carded_ok or not pre_carded
        for newer in _NEWER_TOOLS
        if tool_name not in newer
        for watch_tools in (
            WATCH_CONFIRMED_TOOLS,
            WATCH_CONFIRMED_TOOLS - {"update_watch"},
            # A session bound while `watch_approval` was skip: the rest still asked.
            WATCH_CONFIRMED_TOOLS - WATCH_APPROVAL_TOOLS,
            # A session bound while `compute_approval` was skip, alone or with the
            # watch skip: the rest still asked.
            WATCH_CONFIRMED_TOOLS - COMPUTE_APPROVAL_TOOLS,
            WATCH_CONFIRMED_TOOLS - WATCH_APPROVAL_TOOLS - COMPUTE_APPROVAL_TOOLS,
            frozenset[str](),
        )
        for reach_tools in (every_turn, REACH_APPROVAL_TOOLS, frozenset[str]())
        if (watch_tools or tool_name not in WATCH_CONFIRMED_TOOLS)
        and (tool_name in watch_tools or tool_name != "update_watch")
        and (tool_name in reach_tools or tool_name not in every_turn)
    ):
        for asks_before_publishing, session_toolset in (
            (asks, each) for asks in (False, True) for each in toolsets
        ):
            for daimon_rule_tools, has_skills in product(
                dict.fromkeys((frozenset[str](), rule_tools)), skill_variants
            ):
                tools = session_tools(
                    agent,
                    hidden,
                    tool_safety=runtime.settings.tool_safety,
                    public_url=None if public_url is None else str(public_url),
                    asks_before_publishing=asks_before_publishing,
                    confirmed_tools=confirmed_tools,
                    daimon_rule_tools=daimon_rule_tools,
                    toolset=session_toolset,
                    legacy_memory_servers=session_toolset.legacy_memory_servers(
                        get_repo_memory_settings(runtime.settings).legacy_servers
                    ),
                    has_skills=has_skills,
                )
                stripped = (
                    (WATCH_CONFIRMED_TOOLS if pre_watch else frozenset[str]())
                    | pre_gates
                    | (carded if pre_carded else frozenset[str]())
                    | newer
                )
                if stripped:
                    # Policy-on sessions add these gates implicitly too. Rebuild the exact
                    # older template for other actions only; no old hash can authorize
                    # watch enrollment, rotation, a carded tool or a reach approval.
                    tools = _without_configs(tools, stripped)
                templates = [tools]
                if asks_before_publishing and tool_name != "artifact_publish":
                    # Bound before a page asked: it proves every other card, never a page's.
                    templates.append(_without_configs(tools, frozenset({"artifact_publish"})))
                if listed_by_name and tool_name not in LISTED_WITH_PROXY:
                    # Bound before a toolset listed by name got these: it held them off.
                    templates += [_turned_off(each, LISTED_WITH_PROXY) for each in templates]
                for template in templates:
                    if hash_tools(template) == recorded.tools_sha256 and has_confirmation_gate(
                        [tool.model_dump(mode="json") for tool in template], tool_name=tool_name
                    ):
                        return True
    return False
