"""Pure decision logic for `AutoApprove` tool confirmations.

This module is pure — no `anthropic` client, no `httpx`, no DB, no clock —
so the dedup rule (which `tool_use_id`s are still fresh) is unit-testable
without a fake stream, which is exactly where a reconnect-dedup bug would
otherwise hide. The SEND itself (`anthropic.beta.sessions.events.send(...)`)
stays in `driver.py` because it is I/O; this module only decides WHAT to
send.

`build_confirmation_events` hardcodes `result="allow"` because it serves
`AutoApprove` only. The per-call posture, `PolicyApproval`, has its own pair:
`tool_calls_for` turns the blocked ids into `ToolCall`s from the folded
state, and `build_decision_events` sends each call's own allow/deny.

The decider builders are the policy shells over
`daimon.core.tool_safety.decide_tool_call`. `unattended_decider` never waits
on anyone; `interactive_decider` hands `ask` verdicts to the adapter's
`ConfirmationHook`. Each takes optional lookups for the call's agent rule and
the call's own MCP annotations (`daimon.core.mcp_tool_annotations`), read only
when they could change the verdict. Neither does I/O of its own — the hook is the only thing
that talks to a platform, and a hook that raises counts as a refusal."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import structlog
from anthropic.types.beta.sessions import BetaManagedAgentsUserToolConfirmationEventParams
from anthropic.types.beta.sessions.beta_managed_agents_session_status_idle_event import StopReason
from daimon.core.approval_gate import ApprovalGate
from daimon.core.confirmation import (
    ApprovedConfirmation,
    CardRefusal,
    ConfirmationHook,
    ConfirmationPrompt,
    ServerSkillUpdateCard,
    StalePreview,
    ToolRuleCardReference,
    no_confirmation_surface,
    prompt_for_tool_call,
)
from daimon.core.defaults.metadata import is_private_routine_stamp
from daimon.core.described.asks import owner_proxy_refusal
from daimon.core.described.presentation import PRESENTATIONS, Presentation, presentation_for
from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE
from daimon.core.host_calls import REFUSED_TEXT
from daimon.core.own_tools import candidate_old_names
from daimon.core.stores import agent_tool_rules, server_skills
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    WILDCARD_TOOL,
    WITHHELD_ANNOTATIONS,
    ResolvedAgentToolRule,
    SessionAnnotationLookup,
    ToolAnnotations,
    ToolCall,
    ToolSafetyPolicy,
    ToolVerdict,
    annotation_use,
    classify_tool,
    decide_tool_call,
    gate_protected_tool,
    is_publish_call,
    operator_refusal,
    proxy_refusal,
    stricter_agent_tool_rule,
    unwrap_daimon_call,
)
from daimon.core.turn.posture import (
    PolicyApproval,
    RequireApproval,
    ToolCallDecider,
    ToolConfirmation,
    ToolConfirmationResult,
)
from daimon.core.turn.state import ToolUseBlock, TurnState
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.stores.domain import TurnOriginRow

log = structlog.get_logger(__name__)
RuleLookup = Callable[[ToolCall], Awaitable[ResolvedAgentToolRule | None]]
AnnotationLookup = Callable[[ToolCall], Awaitable[ToolAnnotations | None]]
RuleCardFor = Callable[[ToolCall], ToolRuleCardReference | None]

SkillUpdateLookup = Callable[[ToolCall], Awaitable[ServerSkillUpdateCard | None]]
"""The waiting update a skill-approval call names, read from the mirror."""


def channel_for_tool_rules(
    *, platform: str, channel_id: str | None, private_dm_id: str | None
) -> str | None:
    """Use the execution channel; routine privacy does not make it a DM."""
    genuine_dm = private_dm_id is not None and not is_private_routine_stamp(private_dm_id)
    if genuine_dm or channel_id is None:
        return None
    return channel_id.partition(":")[0] if platform == "slack" else channel_id


def skill_update_lookup(
    factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID
) -> SkillUpdateLookup:
    """Read the mirror a skill-approval call names; `None` when it is gone or moved on."""

    async def _lookup(call: ToolCall) -> ServerSkillUpdateCard | None:
        skill_id, digest = call.input.get("skill_id"), call.input.get("digest")
        if not isinstance(skill_id, str) or not isinstance(digest, str):
            return None
        async with factory() as session:
            mirror = await server_skills.mirror_of_skill(
                session, tenant_id=tenant_id, skill_id=skill_id
            )
        if mirror is None or mirror.pending_digest != digest:
            return None
        return ServerSkillUpdateCard(
            name=mirror.name,
            version=mirror.version_label,
            new_version=mirror.pending_label,
            changes=mirror.pending_changes or {},
        )

    return _lookup


def agent_rule_lookup(
    factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    server_urls: Mapping[str, str],
    channel_id: str | None = None,
    also_urls: Mapping[str, str] | None = None,
) -> RuleLookup:
    """Capture a session's agent and endpoint bindings; read the row per call.

    `also_urls` names a second endpoint a server's rules may be bound to. The
    session re-points a `daimon-mcp` entry that names a foreign URL at the
    deployment's own (`heal_reserved_server`), so a rule saved against either
    address is about the server the session really talks to; the stricter of
    the matches applies.
    """

    async def _lookup(call: ToolCall) -> ResolvedAgentToolRule | None:
        name = call.server_name or ""
        urls = [
            url
            for url in dict.fromkeys((server_urls.get(name), (also_urls or {}).get(name)))
            if url is not None
        ]
        if not urls:
            return None
        resolved: ResolvedAgentToolRule | None = None
        # Only the deployment's own daimon server has a wildcard, and only when
        # the caller named its endpoint (`also_urls`), as the session does.
        wildcard = name == DAIMON_SERVER_NAME and name in (also_urls or {})
        async with factory() as session:
            for url in urls:
                resolved = stricter_agent_tool_rule(
                    resolved,
                    await agent_tool_rules.get_for_call(
                        session,
                        tenant_id=tenant_id,
                        agent_id=agent_id,
                        tool_key=call.key,
                        server_url=url,
                        channel_id=channel_id,
                    ),
                )
                if name == DAIMON_SERVER_NAME:
                    # A new own tool keeps the rules of the older tools the call stands for.
                    for old in candidate_old_names(call.tool_name, call.input):
                        resolved = stricter_agent_tool_rule(
                            resolved,
                            await agent_tool_rules.get_for_call(
                                session,
                                tenant_id=tenant_id,
                                agent_id=agent_id,
                                tool_key=f"{name}/{old}",
                                server_url=url,
                                channel_id=channel_id,
                            ),
                        )
                if wildcard:
                    # `daimon-mcp/*`: only an agent-wide deny means anything.
                    sweeping = await agent_tool_rules.get_for_call(
                        session,
                        tenant_id=tenant_id,
                        agent_id=agent_id,
                        tool_key=f"{name}/{WILDCARD_TOOL}",
                        server_url=url,
                    )
                    if sweeping is not None and sweeping.rule == "deny":
                        resolved = stricter_agent_tool_rule(resolved, sweeping)
        return resolved

    return _lookup


def origin_rule_lookup(
    factory: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    server_urls: Mapping[str, str],
    *,
    also_urls: Mapping[str, str] | None = None,
) -> RuleLookup:
    """The rules a call relayed for `origin`'s turn reads: its agent's, and its channel's as a
    chat turn's (`channel_for_tool_rules`), never a DM's."""
    from daimon.core.turn_origin import origin_place

    return agent_rule_lookup(
        factory,
        tenant_id=origin.tenant_id,
        agent_id=origin.responder_ma_agent_id,
        server_urls=server_urls,
        also_urls=also_urls,
        channel_id=None
        if origin_place(origin) == "dm"
        else channel_for_tool_rules(
            platform=origin.platform, channel_id=origin.parent_channel_id, private_dm_id=None
        ),
    )


async def daimon_rule_tools_for(
    factory: async_sessionmaker[AsyncSession],
    policy: ToolSafetyPolicy,
    *,
    tenant_id: uuid.UUID | None,
    agent_id: str,
) -> frozenset[str]:
    """The daimon tools this agent has an ask or deny rule on, for a session's tools.

    Empty, with no read, while rules are not applied (`tool_safety.enabled` and
    `agent_rules`). Read once per bind, so a rule added or cleared reaches the
    session's tools hash, and with it the session, on the next turn.
    """
    if (
        tenant_id is None
        or not getattr(policy, "enabled", False)
        or not getattr(policy, "agent_rules", False)
    ):
        return frozenset()
    async with factory() as session:
        return await agent_tool_rules.daimon_rule_tools(
            session, tenant_id=tenant_id, agent_id=agent_id
        )


async def rule_for(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    rules_for: RuleLookup | None,
    *,
    skip: bool = False,
    always: bool = False,
) -> tuple[ResolvedAgentToolRule | None, bool]:
    """`skip` leaves the lookup out: daimon's own server for an agent with no rule on it.
    `always` reads the rule even with the policy or its agent rules off, for a call that a
    rule may only refuse there (`owner_tools`)."""
    if (
        skip
        or (not always and not (policy.enabled and policy.agent_rules))
        or rules_for is None
        or call.server_name is None
    ):
        return None, False
    try:
        return await rules_for(call), False
    except Exception as err:
        log.warning("tool_safety.rule_read_failed", tool=call.key, error=str(err))
        return None, True


async def _annotations(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    trusted_servers: frozenset[str],
    annotations_for: AnnotationLookup | None,
) -> ToolAnnotations | None:
    """The call's own MCP hints, only when they could change the verdict
    (`annotation_use`).

    With no lookup there are no hints and the name decides. A lookup that raises answers
    `None` likewise. Only a session lookup says which servers are trusted: any other
    callable is not asked, and a server the operator listed whose hints this session does
    not trust has its tools taken for writes, since the hint not read might have said so.
    """
    if annotations_for is None:
        return None
    use = annotation_use(
        policy,
        call,
        trusted_servers=trusted_servers,
        lookup=annotations_for if isinstance(annotations_for, SessionAnnotationLookup) else None,
    )
    if use == "none":
        return None
    if use == "withheld":
        return WITHHELD_ANNOTATIONS
    if use == "unread":
        # A listed server this session does not read: a write where a hint could have
        # been read from it before, judged by name where none could.
        assert isinstance(annotations_for, SessionAnnotationLookup)
        stored = await annotations_for.could_have_read(call.server_name or "")
        return WITHHELD_ANNOTATIONS if stored else None
    try:
        hints = await annotations_for(call)
    except Exception as err:
        log.warning("tool_safety.annotations_unavailable", tool=call.key, error=str(err))
        return None
    if use == "tighten" and not (
        hints is not None and (hints.destructive_hint is True or hints.read_only_hint is False)
    ):
        # A pin or a denial under the relay entry's name: the hint may call the tool a
        # write, never a read. Set aside, it leaves a server the operator listed by its
        # attached name where no hint would: a write if a hint could have been read from
        # it before, else judged by name. An attached name not listed was never read.
        assert isinstance(annotations_for, SessionAnnotationLookup)
        name = call.server_name or ""
        if name in policy.trusted_annotations and await annotations_for.could_have_read(name):
            return WITHHELD_ANNOTATIONS
        return None
    return hints


def _log_annotation_allow(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    verdict: ToolVerdict,
    hints: ToolAnnotations | None,
    *,
    attended: bool,
) -> None:
    """Record each call that runs as a read because its server said `readOnlyHint`.

    `by_name` is what the name alone would have made it, so an audit can find
    the calls the hint let through that would otherwise have asked.
    """
    if verdict.outcome != "allow" or verdict.reason != "read" or hints is None:
        return
    if hints.read_only_hint is not True or hints.destructive_hint is True:
        return
    log.info(
        "tool_safety.annotation_read_allowed",
        server=call.server_name,
        tool=call.tool_name,
        attended=attended,
        hint="readOnlyHint",
        by_name=classify_tool(policy, server_name=call.server_name or "", tool_name=call.tool_name),
    )


def _skips_daimon_rules(
    call: ToolCall, trusted_servers: frozenset[str], daimon_rules: bool
) -> bool:
    """Daimon's own server is not looked up for an agent with no rule on it.

    Such an agent keeps today's behaviour on every daimon card, and a paused
    `add_skill`, publish or backend-switch call costs no query.
    """
    # The precomputed rule index covers the reserved name only. Legacy endpoint
    # aliases still need their own name-bound rules read on every paused call.
    return (
        call.server_name == DAIMON_SERVER_NAME
        and call.server_name in trusted_servers
        and not daimon_rules
    )


def _proxied_approval_refusal(
    call: ToolCall, sent_as: str, *, attended: bool
) -> ToolConfirmationResult | None:
    """A tool that waits for the person's Approve, sent through `call_tool`.

    The server refuses it too (`proxy_refusal`); a card here would approve
    nothing, so the model is told at once to call it directly.
    """
    if call.tool_name == sent_as or (message := proxy_refusal(call.tool_name)) is None:
        return None
    log.info(
        "tool_safety.decided",
        tool=call.key,
        outcome="deny",
        reason="proxied_approval_tool",
        attended=attended,
        via=sent_as,
    )
    return ToolConfirmationResult(allow=False, deny_message=message)


def read_error_verdict(verdict: ToolVerdict, *, attended: bool) -> ToolVerdict:
    if verdict.reason == "denied_by_operator":
        return verdict
    return ToolVerdict(
        outcome="ask" if attended else "deny",
        effect="write",
        reason="write_needs_confirmation" if attended else "unattended_write",
    )


#: Stand-in for a blocked id whose `tool_use` event never reached the folded
#: state (a replay window that missed it). Nobody has seen its server, tool
#: or input, so both deciders refuse it outright — a card for it would ask a
#: person to approve something they cannot see.
_UNKNOWN_TOOL = "unknown"

_UNSEEN_MESSAGE = (
    "Refused: daimon could not see this call's server, tool or input, so nobody could "
    "approve it. It did not run. If it is still needed, call the tool again."
)


def _is_unseen(call: ToolCall) -> bool:
    return call.server_name == _UNKNOWN_TOOL and call.tool_name == _UNKNOWN_TOOL


def _unseen_refusal(call: ToolCall) -> ToolConfirmationResult:
    log.warning("tool_safety.unseen_call_refused", tool_use_id=call.tool_use_id)
    return ToolConfirmationResult(allow=False, deny_message=_UNSEEN_MESSAGE)


def pending_confirmation_ids(
    stop_reason: StopReason | None,
    *,
    confirmed: set[str],
) -> list[str]:
    """Return `stop_reason.event_ids` not already in `confirmed`.

    Takes the SDK `StopReason` union directly (not the `session.status_idle`
    event that carries it) so this ONE implementation serves both call
    sites that need it: the live consume loop, which has the idle event
    itself, and the eventless-cycle reconnect branch in `driver.py`, which
    only has the folded `TurnState.stop_reason` (the reducer stores the
    same SDK union verbatim). A second, near-identically-named function for
    the reconnect branch is precisely where a reconnect-dedup bug would
    hide — one function, two callers, zero duplicated dedup logic.

    Order is preserved from `stop_reason.event_ids`. Does NOT mutate
    `confirmed` — the caller owns that step, so "which ids did we just
    claim" stays visible at the call site instead of hidden inside this
    function.

    `None` and any non-`requires_action` member return `[]` rather than
    raising, so neither caller needs a pre-check: the live loop already
    knows `terminal_stop_reason(event) == "requires_action"` before
    calling, and the reconnect branch may have folded a `TurnState` whose
    `stop_reason` is `None` or some other member entirely.
    """
    if stop_reason is None or stop_reason.type != "requires_action":
        return []
    return [tool_use_id for tool_use_id in stop_reason.event_ids if tool_use_id not in confirmed]


def build_confirmation_events(
    ids: Sequence[str],
) -> list[BetaManagedAgentsUserToolConfirmationEventParams]:
    """Build one `user.tool_confirmation` `allow` payload per id, in order."""
    return [
        BetaManagedAgentsUserToolConfirmationEventParams(
            type="user.tool_confirmation",
            result="allow",
            tool_use_id=tool_use_id,
        )
        for tool_use_id in ids
    ]


def tool_calls_for(state: TurnState, ids: Sequence[str]) -> list[ToolCall]:
    """One `ToolCall` per blocked id, from the tool-use blocks in `state`."""
    blocks = {b.id: b for b in state.content if isinstance(b, ToolUseBlock)}
    calls: list[ToolCall] = []
    for tool_use_id in ids:
        block = blocks.get(tool_use_id)
        if block is None:
            calls.append(
                ToolCall(
                    tool_use_id=tool_use_id, server_name=_UNKNOWN_TOOL, tool_name=_UNKNOWN_TOOL
                )
            )
            continue
        calls.append(
            ToolCall(
                tool_use_id=tool_use_id,
                server_name=block.mcp_server_name,
                tool_name=block.name,
                input=dict(block.input),
                permission=block.evaluated_permission
                if block.id.startswith("selfhosted:tool:")
                else None,
            )
        )
    return calls


def build_decision_events(
    decisions: Iterable[tuple[str, ToolConfirmationResult]],
) -> list[BetaManagedAgentsUserToolConfirmationEventParams]:
    """One `user.tool_confirmation` per `(tool_use_id, result)`, in order."""
    events: list[BetaManagedAgentsUserToolConfirmationEventParams] = []
    for tool_use_id, result in decisions:
        if result.allow:
            events.append(
                BetaManagedAgentsUserToolConfirmationEventParams(
                    type="user.tool_confirmation", result="allow", tool_use_id=tool_use_id
                )
            )
            continue
        event = BetaManagedAgentsUserToolConfirmationEventParams(
            type="user.tool_confirmation", result="deny", tool_use_id=tool_use_id
        )
        if result.deny_message:
            event["deny_message"] = result.deny_message
        events.append(event)
    return events


def refusal_message(call: ToolCall, verdict: ToolVerdict) -> str:
    """What the model is told when `call` is refused without a person."""
    if verdict.reason == "denied_by_operator":
        return operator_refusal(call.key)
    if verdict.reason == "agent_rule_deny":
        return f"Refused: this agent's tool rule denies {call.key}. Do not retry it."
    if verdict.reason == "agent_rule_ask":
        return (
            f"Refused: this agent's tool rule requires approval for {call.key}, "
            "and nobody is here to approve. Do not retry it."
        )
    if verdict.reason == "unattended_publish":
        return (
            f"Refused: {call.tool_name} publishes, which this agent does only after the "
            "requester approves it, and nobody is here to approve. Do not retry it in this run."
        )
    return (
        f"Refused: {call.key} changes data outside this conversation and nobody is here to "
        "approve it, so it did not run. Do not retry it in this run; report what you "
        "would have written instead."
    )


def _card_failed_message(call: ToolCall) -> str:
    return (
        f"The approval card for {call.key} could not be shown, so it did not run and the "
        "person did not refuse it. Do not retry it. Tell the person in one line that the "
        "approval card could not be shown, so nothing was changed, and they can ask again."
    )


def _answer_message(call: ToolCall, answer: str) -> str:
    if call.tool_name == "approve_reach":
        from daimon.core.outbound.reach import DECLINED

        log.info("reach.declined", answer=answer)
        return DECLINED
    if answer == "expired":
        return (
            f"Nobody approved {call.key} in time, so it did not run. Do not retry it. "
            "Tell the person in one line: ask again and approve the card when it appears."
        )
    return (
        f"The user denied {call.key}; it did not run. Do not retry it. Ask them what "
        "they want instead."
    )


async def tool_call_verdict(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    *,
    attended: bool,
    trusted_servers: frozenset[str],
    confirmed_tools: frozenset[str],
    agent_rule: ResolvedAgentToolRule | None,
    annotations_for: AnnotationLookup | None = None,
    owner_tools: frozenset[str] = frozenset(),
    owner_features: frozenset[str] = frozenset(),
    table: Mapping[str, Described] = TABLE,
) -> ToolVerdict:
    """Decide one attended or unattended call; both deciders come through here.

    `annotation_use` checks operator trust before invoking the callback,
    even if that callback was built for an untrusted server; a callback that is
    not a `SessionAnnotationLookup` is never invoked. Where a trusted or listed
    server gives no usable hint for the tool (no list, a list silent on the tool, a hint
    set aside for a pin under its relay entry's name), `_annotations` says whether the
    name decides or the tool is taken for a write (`mcp_annotation_lookup` states the
    rule).
    """
    hints = await _annotations(policy, call, trusted_servers, annotations_for)
    verdict = decide_tool_call(
        policy,
        call,
        attended=attended,
        trusted_servers=trusted_servers,
        confirmed_tools=confirmed_tools,
        agent_rule=agent_rule,
        annotations=hints,
        owner_tools=owner_tools,
        owner_features=owner_features,
        table=table,
    )
    _log_annotation_allow(policy, call, verdict, hints, attended=attended)
    return verdict


def unattended_decider(
    policy: ToolSafetyPolicy,
    *,
    trusted_servers: frozenset[str] = frozenset(),
    confirmed_tools: frozenset[str] = frozenset(),
    rules_for: RuleLookup | None = None,
    daimon_rules: bool = False,
    annotations_for: AnnotationLookup | None = None,
    owner_tools: frozenset[str] = frozenset(),
    owner_features: frozenset[str] = frozenset(),
    table: Mapping[str, Described] = TABLE,
) -> ToolCallDecider:
    """Decider for runs nobody is watching: reads run, writes are refused
    unless the operator allowed them there. `owner_tools` run as their owner's
    (`tool_safety._decide_tool_call`). `owner_features` and `table` are
    `decide_tool_call`'s."""

    async def _decide(call: ToolCall) -> ToolConfirmationResult:
        if _is_unseen(call):
            return _unseen_refusal(call)
        sent_as = call.tool_name
        call = unwrap_daimon_call(call, trusted_servers)
        if (refusal := _proxied_approval_refusal(call, sent_as, attended=False)) is not None:
            return refusal
        rule, read_error = await rule_for(
            policy,
            call,
            rules_for,
            skip=_skips_daimon_rules(call, trusted_servers, daimon_rules),
            always=call.tool_name in owner_tools and call.server_name in trusted_servers,
        )
        verdict = await tool_call_verdict(
            policy,
            call,
            attended=False,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            agent_rule=rule,
            annotations_for=annotations_for,
            owner_tools=owner_tools,
            owner_features=owner_features,
            table=table,
        )
        if read_error:
            verdict = read_error_verdict(verdict, attended=False)
        log.info(
            "tool_safety.decided",
            tool=call.key,
            outcome=verdict.outcome,
            reason=verdict.reason,
            attended=False,
            **({"rule": rule.rule} if verdict.reason.startswith("agent_rule_") and rule else {}),
            **({"via": sent_as} if sent_as != call.tool_name else {}),
        )
        if verdict.outcome == "allow":
            return ToolConfirmationResult(allow=True, verdict=verdict)
        return ToolConfirmationResult(
            allow=False, deny_message=refusal_message(call, verdict), verdict=verdict
        )

    return _decide


CARD_TURN_MARGIN = timedelta(seconds=5)
SKILL_UPDATE_UNREADABLE = "Couldn't load this update. Check the skill again."
#: Too little time left to show a card someone could answer: refuse instead.
NO_TIME_TO_ASK_MESSAGE = (
    "There isn't enough time left to ask for approval here. Ask again to redo it."
)


def card_timeout(policy: ToolSafetyPolicy, *, now: datetime) -> timedelta:
    """How long a card may wait: its policy timeout, never past the running turn's end.

    A card shows its expiry, so it must never promise a time the turn can't keep.
    """
    from daimon.core.turn.ceiling import current_turn_deadline

    timeout = timedelta(seconds=policy.confirmation_timeout_s)
    deadline = current_turn_deadline.get()
    if deadline is None:
        return timeout
    # A little before the turn's end, so the card expires (and says so) before the
    # turn's own cancellation would retire it as stopped.
    return max(timedelta(0), min(timeout, deadline - CARD_TURN_MARGIN - now))


def _owner_prompt(
    generic: ConfirmationPrompt,
    call: ToolCall,
    sent_as: str,
    verdict: ToolVerdict,
    *,
    table: Mapping[str, Described],
    presentations: Mapping[tuple[str, str | None], Presentation],
) -> ConfirmationPrompt:
    """The in-turn card for `call`: `generic` for any ask but the owner's rule's, which
    reads in its presentation's words as the stored card does
    (`host_calls.requested_call_card`): what is about to happen, then the consequence,
    then each fact on its own line. Who may answer and when it expires stay `generic`'s.

    Refused (`CardRefusal`, to the agent) with no card: a call sent through `call_tool`,
    as the session pauses on the tool's own name, and a part with no authored
    presentation, as an owner's card is never worded from a tool's name or arguments."""
    if verdict.reason != "owner_rule_ask" or (described := table.get(call.tool_name)) is None:
        return generic
    if call.tool_name != sent_as:
        raise CardRefusal(owner_proxy_refusal(call.tool_name))
    part = described.picked(call.input)
    presentation = presentation_for(
        call.tool_name, None if part is None else part.name, presentations=presentations
    )
    if presentation is None:
        raise CardRefusal(REFUSED_TEXT)
    lines = presentation.lines(call.input)
    return ConfirmationPrompt(
        title=presentation.title(call.input),
        consequence=lines[0] if lines else None,
        visible_lines=lines[1:],
        requester_platform_user_id=generic.requester_platform_user_id,
        expires_at=generic.expires_at,
    )


def interactive_decider(
    policy: ToolSafetyPolicy,
    *,
    requester_platform_user_id: str,
    confirm: ConfirmationHook = no_confirmation_surface,
    trusted_servers: frozenset[str] = frozenset(),
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    confirmed_tools: frozenset[str] = frozenset(),
    rules_for: RuleLookup | None = None,
    rule_card_for: RuleCardFor | None = None,
    daimon_rules: bool = False,
    annotations_for: AnnotationLookup | None = None,
    approval_gate_for: Callable[[], Awaitable[ApprovalGate | None]] | None = None,
    server_urls: Mapping[str, str] | None = None,
    skill_update_for: SkillUpdateLookup | None = None,
    owner_features: frozenset[str] = frozenset(),
    table: Mapping[str, Described] = TABLE,
    presentations: Mapping[tuple[str, str | None], Presentation] = PRESENTATIONS,
) -> ToolCallDecider:
    """Decider for chat: reads run, writes wait for `confirm`.

    `confirm` is the adapter's card hook; the default refuses, which is what a
    surface without cards gets. A hook that raises is logged and the write is
    refused, with words saying the card could not be shown — a write never
    runs because the card failed to post.
    Overrides require an effective server binding and a fresh `approval_gate_for`
    read after classification. A missing or failed read falls back to the card.
    `owner_features` and `table` are `decide_tool_call`'s; `presentations`, `_owner_card`'s.
    """

    async def _decide(call: ToolCall) -> ToolConfirmationResult:
        if _is_unseen(call):
            return _unseen_refusal(call)
        sent_as = call.tool_name
        call = unwrap_daimon_call(call, trusted_servers)
        if (refusal := _proxied_approval_refusal(call, sent_as, attended=True)) is not None:
            return refusal
        rule, read_error = await rule_for(
            policy, call, rules_for, skip=_skips_daimon_rules(call, trusted_servers, daimon_rules)
        )
        verdict = await tool_call_verdict(
            policy,
            call,
            attended=True,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            agent_rule=rule,
            annotations_for=annotations_for,
            owner_features=owner_features,
            table=table,
        )
        if read_error:
            verdict = read_error_verdict(verdict, attended=True)
        protected_name = gate_protected_tool(call.tool_name)
        if (
            policy.enabled
            and not protected_name
            and approval_gate_for is not None
            and call.server_name in (server_urls or {})
            and not read_error
            and verdict.outcome == "ask"
            and verdict.reason == "write_needs_confirmation"
            and bool(call.server_name)
            and call.server_name not in trusted_servers
            and "/" not in call.server_name
        ):
            # The admission value is diagnostic only. Re-read after all rule and
            # annotation awaits, immediately before granting automatic authority.
            try:
                gate = await approval_gate_for()
            except Exception:
                log.warning("tool_safety.gate_override_read_failed", tool=call.key)
                gate = None
            if gate is not None and gate.value == "off" and gate.set_by:
                log.info(
                    "tool_safety.gate_override_allowed",
                    tool=call.key,
                    outcome="allow",
                    reason="approval_gate_off",
                    attended=True,
                    scope=gate.scope,
                    set_by=gate.set_by,
                    tenant_id=str(gate.tenant_id) if gate.tenant_id is not None else None,
                )
                return ToolConfirmationResult(allow=True)
        log.info(
            "tool_safety.decided",
            tool=call.key,
            outcome=verdict.outcome,
            reason=verdict.reason,
            attended=True,
            **({"rule": rule.rule} if verdict.reason.startswith("agent_rule_") and rule else {}),
            **({"via": sent_as} if sent_as != call.tool_name else {}),
        )
        if verdict.outcome == "allow":
            return ToolConfirmationResult(allow=True)
        if verdict.outcome == "deny":
            return ToolConfirmationResult(allow=False, deny_message=refusal_message(call, verdict))
        asked = now()
        timeout = card_timeout(policy, now=asked)
        if timeout < CARD_TURN_MARGIN:
            # Never post a card that is already as good as expired.
            log.info("tool_safety.no_time_to_ask", tool=call.key)
            return ToolConfirmationResult(allow=False, deny_message=NO_TIME_TO_ASK_MESSAGE)
        skill_update: ServerSkillUpdateCard | None = None
        if call.tool_name == "approve_server_skill_update" and call.server_name in trusted_servers:
            try:
                skill_update = None if skill_update_for is None else await skill_update_for(call)
            except Exception:
                # Named boundary: a failed read means no card, so the call is denied below.
                log.warning("tool_safety.skill_update_read_failed", tool=call.key)
            if skill_update is None:
                # Approving what the card cannot show would be approving unseen changes.
                return ToolConfirmationResult(allow=False, deny_message=SKILL_UPDATE_UNREADABLE)
        try:
            prompt = prompt_for_tool_call(
                call,
                requester_platform_user_id=requester_platform_user_id,
                now=asked,
                timeout=timeout,
                trusted_servers=trusted_servers,
                server_skill_update=skill_update,
            )
            if policy.enabled and policy.agent_rules:
                prompt = prompt.model_copy(update={"tool_rules_enabled": True})
            if (
                policy.enabled
                and policy.agent_rules
                and verdict.reason == "write_needs_confirmation"
                and not read_error
                and call.server_name not in trusted_servers
                and rule_card_for is not None
            ):
                prompt = prompt.model_copy(update={"tool_rule": rule_card_for(call)})
            if call.tool_name == "approve_reach":
                log.info("reach.approval_requested", title=prompt.title)
            prompt = _owner_prompt(
                prompt, call, sent_as, verdict, table=table, presentations=presentations
            )
            response = await confirm(prompt)
        except Exception as err:
            # Named boundary: prompt validation and the adapter's card must
            # both succeed before the write may run.
            log.warning("tool_safety.confirm_failed", tool=call.key, error=str(err))
            if isinstance(err, StalePreview):
                # The agent moved since the preview (another change this turn): a new
                # preview and confirm fix it, so never "do not retry" (J5).
                return ToolConfirmationResult(allow=False, deny_message=str(err))
            if isinstance(err, CardRefusal):
                # Worded for the person (e.g. another switch landed first): pass it on.
                return ToolConfirmationResult(allow=False, deny_message=str(err))
            return ToolConfirmationResult(allow=False, deny_message=_card_failed_message(call))
        answer = response.answer if isinstance(response, ApprovedConfirmation) else response
        log.info("tool_safety.answered", tool=call.key, answer=answer)
        if answer == "approved":
            if policy.enabled and policy.agent_rules and rules_for is not None:
                latest, read_failed = await rule_for(
                    policy,
                    call,
                    rules_for,
                    skip=_skips_daimon_rules(call, trusted_servers, daimon_rules),
                )
                if read_failed or (latest is not None and latest.rule == "deny"):
                    if isinstance(response, ApprovedConfirmation):
                        await response.retire_unsent()
                    return ToolConfirmationResult(
                        allow=False,
                        deny_message=(
                            refusal_message(
                                call,
                                ToolVerdict(
                                    outcome="deny", effect="write", reason="agent_rule_deny"
                                ),
                            )
                            if not read_failed
                            else f"Refused: could not check this agent's rule for {call.key}."
                        ),
                    )
            return ToolConfirmationResult(
                allow=True,
                retire_unsent=response.retire_unsent
                if isinstance(response, ApprovedConfirmation)
                else None,
            )
        return ToolConfirmationResult(allow=False, deny_message=_answer_message(call, answer))

    return _decide


def chat_tool_confirmation(
    policy: ToolSafetyPolicy,
    *,
    requester_platform_user_id: str,
    confirm: ConfirmationHook | None,
    attended: bool = True,
    trusted_servers: frozenset[str] = frozenset(),
    asks_before_publishing: bool = False,
    confirmed_tools: frozenset[str] = frozenset(),
    rules_for: RuleLookup | None = None,
    rule_card_for: RuleCardFor | None = None,
    annotations_for: AnnotationLookup | None = None,
    daimon_rules: bool = False,
    provider_permissions: bool = False,
    approval_gate_for: Callable[[], Awaitable[ApprovalGate | None]] | None = None,
    server_urls: Mapping[str, str] | None = None,
    skill_update_for: SkillUpdateLookup | None = None,
    owner_features: frozenset[str] = frozenset(),
    table: Mapping[str, Described] = TABLE,
    presentations: Mapping[tuple[str, str | None], Presentation] = PRESENTATIONS,
) -> ToolConfirmation:
    """Posture for a chat turn.

    Disabled keeps `RequireApproval`, as before, unless the session asks
    before publishing (`decide_tool_call`) or the owner's rule decides a tool here.
    `attended=False` is a chat turn nobody asked for just now (a wake continuing earlier
    work): it gets the unattended rules even though it renders into a thread.
    `owner_features` are the owner features on in the turn's snapshot
    (`described.table.owner_features_on`); `table` and `presentations` are the deciders'.
    """
    if (
        not policy.enabled
        and not asks_before_publishing
        and not confirmed_tools
        and not provider_permissions
        and not owner_features
    ):
        return RequireApproval()
    decide = (
        interactive_decider(
            policy,
            requester_platform_user_id=requester_platform_user_id,
            confirm=confirm if confirm is not None else no_confirmation_surface,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            rules_for=rules_for,
            rule_card_for=rule_card_for,
            annotations_for=annotations_for,
            daimon_rules=daimon_rules,
            approval_gate_for=approval_gate_for,
            server_urls=server_urls,
            skill_update_for=skill_update_for,
            owner_features=owner_features,
            table=table,
            presentations=presentations,
        )
        if attended
        else unattended_decider(
            policy,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            rules_for=rules_for,
            annotations_for=annotations_for,
            daimon_rules=daimon_rules,
            owner_features=owner_features,
        )
    )
    if not policy.enabled and not provider_permissions:
        decide = _selected_only(
            decide,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            asks_before_publishing=asks_before_publishing,
            owner_features=owner_features,
            table=table,
        )
    return PolicyApproval(decide=decide)


def _owner_decides(
    call: ToolCall,
    trusted_servers: frozenset[str],
    *,
    owner_features: frozenset[str],
    table: Mapping[str, Described],
) -> bool:
    """Whether the owner's rule decides `call` (through `call_tool` too) where
    `owner_features` are on, as `table` describes Daimon's tools."""
    inner = unwrap_daimon_call(call, trusted_servers)
    described = table.get(inner.tool_name) if inner.server_name in trusted_servers else None
    return described is not None and described.rule_for(inner.input, owner_features) == "owner"


def _selected_only(
    decide: ToolCallDecider,
    *,
    trusted_servers: frozenset[str],
    confirmed_tools: frozenset[str],
    asks_before_publishing: bool,
    owner_features: frozenset[str] = frozenset(),
    table: Mapping[str, Described] = TABLE,
) -> ToolCallDecider:
    """Tool safety off: only explicitly selected calls are decided, and calls the owner's
    rule decides where `owner_features` are on; others are refused, as `RequireApproval`
    would have ended the turn before it ran. `table` is `decide_tool_call`'s."""

    async def _decide(call: ToolCall) -> ToolConfirmationResult:
        if _is_unseen(call):
            return _unseen_refusal(call)
        if (
            (asks_before_publishing and is_publish_call(call, trusted_servers))
            or (call.server_name in trusted_servers and call.tool_name in confirmed_tools)
            or _owner_decides(call, trusted_servers, owner_features=owner_features, table=table)
        ):
            return await decide(call)
        return ToolConfirmationResult(
            allow=False,
            deny_message=f"Refused: {call.key} waits for an approval nobody here can give, "
            "so it did not run. Do not retry it.",
        )

    return _decide
