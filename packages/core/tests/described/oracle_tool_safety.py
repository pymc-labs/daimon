"""Main's tool safety check at the stack's base (`9e38db8c0`, with main's fix of its deny),
kept whole as the oracle.

This is `daimon.core.tool_safety.decide_tool_call` and every helper it reads to decide a call,
as they stood before the decision was computed from the description, with today's lists taken
from `frozen_lists` and the older tools a new one stands for from `frozen_old_names`. It is
test code: the grids prove the product's check answers as this one does. It is never a
second rule in product code, and nothing outside the tests imports it.

Only the decision logic is copied. The types around it (`ToolCall`, `ToolVerdict`, the policy,
`classify_tool` for other servers' names and `unwrap_daimon_call`, which reads no list) are
main's own. When the stack rebases onto a change of main's check, this copy is taken again from
the new base; it is never edited to make a test pass.
"""

from collections.abc import Mapping

from daimon.core.tool_safety import (
    ANY_KEY,
    DAIMON_SERVER_NAME,
    PROXY_TOOL_NAME,
    SERVER_SEPARATOR,
    ResolvedAgentToolRule,
    ToolAnnotations,
    ToolCall,
    ToolEffect,
    ToolSafetyPolicy,
    ToolVerdict,
    classify_tool,
    unwrap_daimon_call,
)

from .frozen_lists import (
    APPROVAL_SKIPPABLE_TOOLS,
    BACKEND_SWITCH_TOOLS,
    CONFIRMED_DAIMON_TOOLS,
    MICROSOFT_SEND_TOOLS,
    PERMISSION_SETTER_TOOLS,
    PROVIDER_MOVE_TOOLS,
    PUBLISH_TOOLS,
    WATCH_CONFIRMED_TOOLS,
)
from .frozen_old_names import candidate_old_names


def _always_confirmed_tools() -> frozenset[str]:
    """Every other confirmation-table entry requires review when policy is on."""
    return (
        frozenset(CONFIRMED_DAIMON_TOOLS)
        - frozenset({"lead_intake_resolve"})
        - BACKEND_SWITCH_TOOLS
        - MICROSOFT_SEND_TOOLS[True]
    )


def approval_skipped_tools(confirmed_tools: frozenset[str]) -> frozenset[str]:
    """The tools whose card an approval setting skips, as a turn's `confirmed_tools` says."""
    if not confirmed_tools >= WATCH_CONFIRMED_TOOLS - APPROVAL_SKIPPABLE_TOOLS:
        return frozenset()
    return APPROVAL_SKIPPABLE_TOOLS - confirmed_tools


def gate_protected_tool(tool_name: str) -> bool:
    """Names that never receive automatic authority from a gate override."""
    return (
        tool_name in CONFIRMED_DAIMON_TOOLS
        or tool_name in PUBLISH_TOOLS
        or tool_name in PERMISSION_SETTER_TOOLS
        or tool_name == PROXY_TOOL_NAME
        or (
            tool_name.startswith(("set_", "clear_", "grant_", "revoke_", "configure_"))
            and any(
                part in tool_name
                for part in ("permission", "approval", "policy", "rule", "admin", "gate")
            )
        )
    )


def _listed(keys: tuple[str, ...], *, server_name: str, tool_name: str) -> bool:
    return f"{server_name}/{tool_name}" in keys or server_name in keys


def operator_denied_key(
    policy: ToolSafetyPolicy,
    *,
    server_name: str,
    tool_name: str,
    arguments: Mapping[str, object] | None = None,
    own: bool = False,
) -> str | None:
    """The key the operator's deny list (`denied`) refuses this call under, or `None`."""
    olds = sorted(candidate_old_names(tool_name, arguments)) if own else []
    for name in (tool_name, *olds):
        if _listed(policy.denied, server_name=server_name, tool_name=name):
            return f"{server_name}/{name}"
    return None


def _gated(server_name: str | None, trusted_servers: frozenset[str]) -> bool:
    return server_name is not None and server_name not in trusted_servers


def _confirmed_daimon_write(
    call: ToolCall,
    *,
    trusted_servers: frozenset[str],
    confirmed_tools: frozenset[str] = frozenset(),
) -> bool:
    field = (
        CONFIRMED_DAIMON_TOOLS.get(call.tool_name)
        if call.tool_name in _always_confirmed_tools() or call.tool_name in confirmed_tools
        else None
    )
    return (
        (call.server_name == DAIMON_SERVER_NAME or call.server_name in trusted_servers)
        and field is not None
        and call.input.get(field) is not None
    )


def is_publish_call(call: ToolCall, trusted_servers: frozenset[str]) -> bool:
    """`call` publishes through daimon's own server (`PUBLISH_TOOLS`)."""
    return call.server_name in trusted_servers and call.tool_name in PUBLISH_TOOLS


def decide_tool_call(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    *,
    attended: bool,
    trusted_servers: frozenset[str] = frozenset(),
    annotations: ToolAnnotations | None = None,
    confirmed_tools: frozenset[str] = frozenset(),
    agent_rule: ResolvedAgentToolRule | None = None,
    owner_tools: frozenset[str] = frozenset(),
) -> ToolVerdict:
    """Provider permission can tighten a host verdict, never grant consent."""
    verdict = _decide_tool_call(
        policy,
        call,
        attended=attended,
        trusted_servers=trusted_servers,
        annotations=annotations,
        confirmed_tools=confirmed_tools,
        agent_rule=agent_rule,
        owner_tools=owner_tools,
    )
    if call.permission == "deny":
        return ToolVerdict(outcome="deny", effect=verdict.effect, reason="agent_rule_deny")
    inner = unwrap_daimon_call(call, trusted_servers)
    preview = (
        inner.server_name in trusted_servers
        and inner.tool_name in PROVIDER_MOVE_TOOLS
        and inner.input.get(CONFIRMED_DAIMON_TOOLS[inner.tool_name]) is None
    )
    if call.permission == "ask" and verdict.outcome == "allow" and not preview:
        return ToolVerdict(
            outcome="ask" if attended else "deny", effect=verdict.effect, reason="agent_rule_ask"
        )
    return verdict


def _decide_tool_call(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    *,
    attended: bool,
    trusted_servers: frozenset[str] = frozenset(),
    annotations: ToolAnnotations | None = None,
    confirmed_tools: frozenset[str] = frozenset(),
    agent_rule: ResolvedAgentToolRule | None = None,
    owner_tools: frozenset[str] = frozenset(),
) -> ToolVerdict:
    """Decide one blocked call, as main's `_decide_tool_call` at the stack's base."""
    trusted = call.server_name is not None and call.server_name in trusted_servers
    if (
        trusted
        and call.server_name is not None
        and operator_denied_key(
            policy,
            server_name=call.server_name,
            tool_name=call.tool_name,
            arguments=call.input,
            own=True,
        )
        is not None
    ):
        return ToolVerdict(outcome="deny", effect="write", reason="denied_by_operator")
    if (
        not attended
        and trusted
        and call.tool_name in owner_tools
        and _confirmed_daimon_write(
            call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
        )
    ):
        return _owner_verdict(policy, call, agent_rule)
    trusted_rule = agent_rule if trusted and policy.enabled and policy.agent_rules else None
    if trusted_rule is not None and trusted_rule.rule == "deny":
        confirmed = _confirmed_daimon_write(
            call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
        )
        assert call.server_name is not None
        return ToolVerdict(
            outcome="deny",
            effect="write"
            if confirmed or is_publish_call(call, trusted_servers)
            else classify_tool(policy, server_name=call.server_name, tool_name=call.tool_name),
            reason="agent_rule_deny",
        )
    if is_publish_call(call, trusted_servers):
        if attended:
            return ToolVerdict(outcome="ask", effect="write", reason="publish_needs_confirmation")
        return ToolVerdict(outcome="deny", effect="write", reason="unattended_publish")
    if (
        not policy.enabled
        and call.server_name in trusted_servers
        and call.tool_name in confirmed_tools
        and _confirmed_daimon_write(
            call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
        )
    ):
        return ToolVerdict(
            outcome="ask" if attended else "deny",
            effect="write",
            reason="write_needs_confirmation" if attended else "unattended_write",
        )
    if not policy.enabled:
        return ToolVerdict(outcome="allow", effect="read", reason="disabled")
    if call.server_name is None:
        return ToolVerdict(outcome="allow", effect="read", reason="not_attached")
    if attended and call.server_name not in trusted_servers and gate_protected_tool(call.tool_name):
        if _listed(policy.denied, server_name=call.server_name, tool_name=call.tool_name):
            return ToolVerdict(outcome="deny", effect="write", reason="denied_by_operator")
        if policy.agent_rules and agent_rule is not None and agent_rule.rule == "deny":
            return ToolVerdict(outcome="deny", effect="write", reason="agent_rule_deny")
        return ToolVerdict(outcome="ask", effect="write", reason="protected_tool_name")
    if SERVER_SEPARATOR in call.server_name and _gated(call.server_name, trusted_servers):
        if _listed(policy.denied, server_name=call.server_name, tool_name=call.tool_name):
            return ToolVerdict(outcome="deny", effect="write", reason="denied_by_operator")
        return ToolVerdict(
            outcome="ask" if attended else "deny",
            effect="write",
            reason="write_needs_confirmation" if attended else "unattended_write",
        )
    effect: ToolEffect
    if _gated(call.server_name, trusted_servers):
        effect = classify_tool(
            policy, server_name=call.server_name, tool_name=call.tool_name, annotations=annotations
        )
    elif _confirmed_daimon_write(
        call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
    ):
        effect = "write"
    elif trusted_rule is not None and trusted_rule.rule == "ask":
        return ToolVerdict(
            outcome="ask" if attended else "deny",
            effect=classify_tool(policy, server_name=call.server_name, tool_name=call.tool_name),
            reason="agent_rule_ask",
        )
    elif trusted_rule is not None:
        return ToolVerdict(outcome="allow", effect="read", reason="agent_rule_allow")
    else:
        return ToolVerdict(outcome="allow", effect="read", reason="not_attached")
    if _listed(policy.denied, server_name=call.server_name, tool_name=call.tool_name):
        return ToolVerdict(outcome="deny", effect=effect, reason="denied_by_operator")
    if policy.agent_rules and _gated(call.server_name, trusted_servers) and agent_rule is not None:
        if agent_rule.rule == "deny":
            return ToolVerdict(outcome="deny", effect=effect, reason="agent_rule_deny")
        if agent_rule.rule == "ask":
            return ToolVerdict(
                outcome="ask" if attended else "deny", effect=effect, reason="agent_rule_ask"
            )
        if attended or agent_rule.scope == "chat_and_routines":
            return ToolVerdict(outcome="allow", effect=effect, reason="agent_rule_allow")
    if effect == "read":
        return ToolVerdict(outcome="allow", effect=effect, reason="read")
    if attended and trusted and call.tool_name in approval_skipped_tools(confirmed_tools):
        if trusted_rule is not None and trusted_rule.rule == "ask":
            return ToolVerdict(outcome="ask", effect=effect, reason="agent_rule_ask")
        return ToolVerdict(outcome="allow", effect=effect, reason="approval_skipped")
    if attended:
        return ToolVerdict(outcome="ask", effect=effect, reason="write_needs_confirmation")
    if not _confirmed_daimon_write(
        call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
    ) and (
        ANY_KEY in policy.unattended_writes
        or _listed(policy.unattended_writes, server_name=call.server_name, tool_name=call.tool_name)
    ):
        return ToolVerdict(outcome="allow", effect=effect, reason="unattended_write_allowed")
    return ToolVerdict(outcome="deny", effect=effect, reason="unattended_write")


def _owner_verdict(
    policy: ToolSafetyPolicy, call: ToolCall, agent_rule: ResolvedAgentToolRule | None
) -> ToolVerdict:
    """A confirmed write in a run nobody watches whose owner a verified rule counts as
    present (`owner_tools`), with the policy on or off. The operator's deny was read before
    this (`_decide_tool_call`)."""
    if agent_rule is not None and agent_rule.rule == "deny":
        return ToolVerdict(outcome="deny", effect="write", reason="agent_rule_deny")
    if agent_rule is not None and agent_rule.rule == "ask":
        return ToolVerdict(outcome="deny", effect="write", reason="agent_rule_ask")
    return ToolVerdict(outcome="allow", effect="write", reason="agent_chat_owner")
