"""The words of a tool safety verdict: what a call is taken for, and why it was decided so.

They are `daimon.core.tool_safety`'s, which re-exports both; they live here so that the
decision (`daimon.core.described.decide`), which sits below the check, can name them.
"""

from __future__ import annotations

from typing import Literal

ToolEffect = Literal["read", "write"]
"""Whether a call is taken for a read or a write."""

VerdictReason = Literal[
    "protected_tool_name",
    #: Enforcement is off for this deployment.
    "disabled",
    #: Not a third-party MCP tool (sandbox tools, daimon's own server).
    "not_attached",
    "read",
    #: A write while a person is present: they are asked first.
    "write_needs_confirmation",
    #: A write in a run nobody is watching, on a server or tool the operator
    #: allowed there.
    "unattended_write_allowed",
    #: A write in a run nobody is watching, not allowed there.
    "unattended_write",
    #: The operator put this server or tool on the deny list.
    "denied_by_operator",
    #: Publishing from a session that asks first, while a person is present.
    "publish_needs_confirmation",
    #: Publishing from a session that asks first, in a run nobody is watching.
    "unattended_publish",
    "agent_rule_allow",
    "agent_rule_ask",
    "agent_rule_deny",
    #: A confirmed write whose card an admin's approval setting skips, in an attended
    #: turn, after every deny and ask rule had its say (`approval_skipped_tools`).
    "approval_skipped",
    #: A confirmed write in a run nobody watches, whose owner the agent-chat rule counts as
    #: present (`owner_tools`), after every deny and ask rule had its say.
    "agent_chat_owner",
    #: A call on the owner's rule that leaves the company or opens access, while a person
    #: is present: they are asked, and no agent rule or approval setting skips it.
    "owner_rule_ask",
]
"""Why a call was allowed, asked or refused."""
