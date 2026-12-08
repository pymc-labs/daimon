"""The tools `daimon.adapters.mcp.tools.lead_intake` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described, OnlyIn
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "lead_intake_decide",
        "lead_intake_get",
        "lead_intake_health",
        "lead_intake_list",
        "lead_intake_read_source",
        "lead_intake_research_subject",
        "lead_intake_resolve",
        "lead_intake_resume",
        "lead_intake_set_research",
        "lead_intake_submit",
    }
)
"""Every tool of this family, as the built servers register them."""

_READ: Final = Today(sealed_exempt="reads")
_OWN: Final = Today(sealed_exempt="own")


def _described(
    name: str, summary: str, op: OpDecl, today: Today, only_in: OnlyIn | None = None
) -> Described:
    return Described(
        tool=ToolDecl(name, summary, op),
        family="lead_intake",
        today=today,
        feature="lead_intake",
        only_in=only_in,
    )


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `service.decide`: stores the step's decision, with no effect yet, and ends the step.
    _described(
        "lead_intake_decide",
        "Save the decision about this incoming email and finish its workflow step.",
        OpDecl("write", "lead_intake_decide", NOT_UNDOABLE, destination="target"),
        _OWN,
        "lead_intake_step",
    ),
    _described(
        "lead_intake_get",
        "Read one lead and how far its follow-up has got.",
        OpDecl("read", "lead_intake_get"),
        _READ,
    ),
    _described(
        "lead_intake_health",
        "See lead counts, the oldest email still waiting and recent failures.",
        OpDecl("read", "lead_intake_health"),
        _READ,
    ),
    _described(
        "lead_intake_list",
        "List the leads you may read.",
        OpDecl("read", "lead_intake_list"),
        _READ,
    ),
    # `service.read_source`: reads the mail. A step's failed read ends the step.
    _described(
        "lead_intake_read_source",
        "Read the text of one incoming email.",
        OpDecl("write", "lead_intake_read_source", NOT_UNDOABLE, destination="target"),
        _READ,
    ),
    # `service.research_subject`: returns the company's domain. With nothing to research
    # it ends the step.
    _described(
        "lead_intake_research_subject",
        "Get the web address of the company behind a lead, to look it up.",
        OpDecl("write", "lead_intake_research_subject", NOT_UNDOABLE, destination="target"),
        _OWN,
        "lead_intake_step",
    ),
    # `service.resolve`: saves the chosen sales records, then `resume` carries delivery on:
    # the lead's post in the sales channel, its sales records and the mail's archive.
    _described(
        "lead_intake_resolve",
        "Apply a person's choice of sales records to a lead and finish delivering it.",
        OpDecl("send", "lead_intake_resolve", NOT_UNDOABLE, destination="target"),
        Today(confirming="resolution", card="lead_intake", sealed_exempt="own"),
    ),
    # `service.resume` / `resume_batch`: retries posting leads, creating their sales
    # records and archiving mail, and scans the mailbox.
    _described(
        "lead_intake_resume",
        "Finish delivering leads that are still waiting, and catch up on new email.",
        OpDecl("send", "lead_intake_resume", NOT_UNDOABLE, destination="target"),
        _OWN,
    ),
    # `service.set_research`: stores the lines for the lead's thread and ends the step.
    _described(
        "lead_intake_set_research",
        "Save a few lines about a lead's company for its thread.",
        OpDecl("write", "lead_intake_set_research", NOT_UNDOABLE, destination="target"),
        _OWN,
        "lead_intake_step",
    ),
    # `service.submit` = `decide` then `resume`: posts the lead's thread in the sales
    # channel, creates its sales records and archives the mail.
    _described(
        "lead_intake_submit",
        "Record the decision on one incoming email, and post a lead in the sales channel "
        "with its sales records.",
        OpDecl("send", "lead_intake_submit", NOT_UNDOABLE, destination="target"),
        _OWN,
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
