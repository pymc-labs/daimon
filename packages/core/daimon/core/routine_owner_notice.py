"""What a routine's owner is told in a direct message when a run fails, or when it ran but
reported that something kept it from its task (`report_routine_problem`). Pure, no I/O.

The routine's agent writes the message from fixed facts only: the routine, why the run
ended in plain words, when, whether its channel was told, the next run and how to pause.
Never the raw error, which can quote a provider message or a file name. When the agent's
turn cannot run, `owner_notice_card` says the same facts plainly. A reported problem is
always the card, from its category alone: the run's own note can name tools, ids or
private content.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Final, Literal, get_args

from daimon.core.cron import InvalidScheduleError, validated_next_slot
from daimon.core.cron_words import routine_phrase
from daimon.core.notice_facts import moment, thing_in
from daimon.core.ops_catalog import reason_label
from daimon.core.platform_words import words_for
from daimon.core.stores.domain import ChatPlatform, RoutineRow
from daimon.core.turn.notices import model_blocked_copy
from daimon.core.turn.termination import TerminationReason

#: What a run may say kept it from its task (`report_routine_problem`'s `category`).
RoutineProblem = Literal[
    "blocked_access", "missing_input", "source_unavailable", "partial_result", "other"
]
ROUTINE_PROBLEMS: Final[tuple[RoutineProblem, ...]] = get_args(RoutineProblem)
#: The tool a run calls, once, when something kept it from its task.
REPORT_PROBLEM_TOOL: Final = "report_routine_problem"

_ASK = "Check its instructions, or ask an admin."
#: What stopped the run and what its owner can do, by category, in a person's words.
_PROBLEMS: Final[Mapping[RoutineProblem, tuple[str, str]]] = {
    "blocked_access": (
        "It was refused access to something it needs.",
        "Ask an admin for that access.",
    ),
    "missing_input": ("Something it starts from was missing.", _ASK),
    "source_unavailable": (
        "A place it reads from could not be reached.",
        "If this keeps happening, ask an admin.",
    ),
    "partial_result": ("It could do only part of its task.", _ASK),
    "other": ("Something kept it from doing its task.", _ASK),
}
_PROBLEM: Final = "problem:"


def problem_reason(problem: RoutineProblem) -> str:
    """The reason the owner is told with for a run that reported `problem`."""
    return f"{_PROBLEM}{problem}"


def problem_of(reason: str) -> RoutineProblem | None:
    """The problem `problem_reason` named; None for a failure or a refusal."""
    if not reason.startswith(_PROBLEM):
        return None
    found = reason.removeprefix(_PROBLEM)
    return found if found in ROUTINE_PROBLEMS else "other"


def _pause(platform: ChatPlatform) -> str:
    said = words_for(platform).say("routines", place="dm")
    return f"To pause it, {said}." if said else "Pause it from the web app."


@dataclass(frozen=True)
class OwnerNoticeFacts:
    """Everything the owner is told; nothing else reaches the agent."""

    routine: str
    agent: str
    what_failed: str
    failed_at: str
    channel_told: bool
    next_run: str | None
    pause: str
    link: str | None
    #: What its owner can do now, if anything.
    to_do: str | None = None
    #: How the run ended, for the card: it failed, an update to Daimon cut it short, or it
    #: ran but reported it could not do its task.
    ending: Literal["failed", "cut_short", "unfinished"] = "failed"
    #: The Discord server the routine belongs to, when it is known; Slack and Teams DMs are
    #: one workspace's already.
    server: str | None = None


def owner_notice_facts(
    row: RoutineRow,
    reason: str,
    *,
    platform: ChatPlatform,
    agent_name: str,
    channel_told: bool,
    now: datetime,
    link: str | None,
    error: str | None = None,
    server: str | None = None,
) -> OwnerNoticeFacts:
    """`error` is the failed run's recorded error; it only picks words, and is never shown."""
    try:
        next_run: str | None = moment(
            validated_next_slot(row.cron_expr, row.timezone, now), platform
        )
    except InvalidScheduleError:
        next_run = None
    cut_short = reason == TerminationReason.INTERRUPTED
    # The web app is the one place with a Run now button (docs/routines.md, "Who may do
    # what"). Without a link, the card says when it runs next.
    to_do = "To run it now, open it in the web app." if cut_short and link is not None else None
    what_failed = reason_label(reason) or "Unknown"
    problem = problem_of(reason)
    known = _PROBLEMS[problem] if problem is not None else model_blocked_copy(error)
    if known is not None:
        what_failed, to_do = known
    return OwnerNoticeFacts(
        routine=row.name or routine_phrase(row.cron_expr, row.timezone),
        agent=agent_name,
        what_failed=what_failed,
        failed_at=moment(now, platform),
        channel_told=channel_told,
        next_run=next_run,
        pause=_pause(platform),
        link=link,
        to_do=to_do,
        ending="unfinished" if known else "cut_short" if cut_short else "failed",
        server=server,
    )


def owner_notice_prompt(facts: OwnerNoticeFacts) -> str:
    """The notice turn's whole prompt: host facts, then what to write."""
    return (
        f"<routine_failure>{json.dumps(asdict(facts))}</routine_failure>\n"
        "A run of one of your routines failed. Write the direct message its owner reads now: "
        "which routine and which server (if the facts name one), what went wrong, when, "
        "whether its channel was told, when it runs next and how to pause it. Use only the "
        "facts above; look nothing up and call no tools. Copy the times and the link exactly "
        "as they are. At most 600 characters; your reply is sent as it is."
    )


def owner_notice_card(facts: OwnerNoticeFacts) -> tuple[str, str]:
    """The plain error card sent when the agent's turn cannot run: title and body."""
    next_run = f"It runs again {facts.next_run}." if facts.next_run else ""
    routine = thing_in(f'Your routine "{facts.routine}"', facts.server)
    if facts.ending == "cut_short":
        title = f"{routine} did not finish"
        lines = (
            f"An update to Daimon stopped it {facts.failed_at} before it finished.",
            _joined(next_run, facts.to_do),
            facts.pause,
            facts.link,
        )
    elif facts.ending == "unfinished":
        title = f"{routine} could not finish its task"
        lines = (
            f"It ran {facts.failed_at}. {facts.what_failed}",
            _joined(next_run, facts.pause),
            facts.to_do,
            facts.link,
        )
    else:
        told = " Its channel was told." if facts.channel_told else ""
        title = f"{routine} failed"
        lines = (
            f"It stopped {facts.failed_at}: {facts.what_failed.lower()}.{told}",
            _joined(next_run, facts.pause),
            facts.link,
        )
    return title, "\n".join(line for line in lines if line)


def _joined(*parts: str | None) -> str:
    return " ".join(part for part in parts if part)
