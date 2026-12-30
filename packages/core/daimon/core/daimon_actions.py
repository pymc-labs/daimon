"""Daimon actions: operations a workflow's Action step runs inside Daimon, not on a server.

An Action names one as `daimon-actions/<name>`. The name `daimon-actions` is reserved: no
connection may take it (`tool_safety.get_mcp_server_name_rejection`). Each action declares
whether it reads or writes, and every workflow rule reads that one fact through
`tool_safety.classify_tool`: publish checks, grants, the unattended decision, test runs and
retries. The scheduler runs them (`daimon.adapters.scheduler.daimon_actions`); each action
authorizes its own run, as a tool's server would.

Pure: no Daimon imports, so the classification can read it without a cycle.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal

#: The reserved server name an Action's tool key uses for a Daimon action.
DAIMON_ACTIONS_SERVER: Final = "daimon-actions"
#: The action that lists the team's work emails; whoever can open its workflow sees them.
COMPANY_EMAILS_TOOL: Final = f"{DAIMON_ACTIONS_SERVER}/company_emails"


@dataclass(frozen=True)
class DaimonAction:
    """What an action does to the world, its name in a person's words, and whether it is
    safe to run again."""

    effect: Literal["read", "write"]
    title: str
    #: Safe to run again after a failure that may have half-run it: its effects are keyed,
    #: so a second run finishes the first's work and never repeats it.
    repeatable: bool = False
    #: A read whose result holds nothing from outside Daimon (no mail, web or chat text).
    #: Left False, a read's result is outside content, as any third-party read's is.
    trusted_output: bool = False
    #: Only an admin may run it: the person the run acts as must be one now
    #: (`daimon.core.admin_steps`).
    admin_only: bool = False


#: Every Daimon action, by name. Actions take no arguments: the run they belong to is all
#: they act on.
DAIMON_ACTIONS: Final = MappingProxyType[str, DaimonAction](
    {
        # Lead intake's workflow (`daimon.core.lead_intake_workflow`): each runs as the
        # bound workflow's owner, and its effects are keyed, so a retry finishes the work.
        "lead_intake_scan": DaimonAction("write", "Read the lead intake mailbox", repeatable=True),
        "lead_intake_apply": DaimonAction("write", "Deliver the decided mail", repeatable=True),
        # Ids only: marking a lead with nothing to look up is its one write.
        "lead_intake_research_due": DaimonAction(
            "write", "List the leads to research", repeatable=True, trusted_output=True
        ),
        # Emails and chat ids Daimon holds about the team, so only an admin's run reads them.
        "company_emails": DaimonAction(
            "read", "List the team's work emails", trusted_output=True, admin_only=True
        ),
    }
)


def daimon_action(server: str, tool: str) -> DaimonAction | None:
    """The Daimon action an Action's `server/tool` names, or None."""
    return DAIMON_ACTIONS.get(tool) if server == DAIMON_ACTIONS_SERVER else None
