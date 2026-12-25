"""Human principal provenance, independent of the tool confirmation policy."""

from __future__ import annotations

from typing import Final

HUMAN_MESSAGE_ORIGINS = frozenset({"chat", "handoff", "task_handoff"})

HELPER_REFUSAL: Final = (
    "You are helping another agent, so you can't do this. Tell it what is needed."
)
PERSON_REFUSAL: Final = "Only a person in this conversation can do this, not a routine."


def person_refusal(human: bool | None, *, helper: bool) -> str | None:
    """Why a turn may not ask for what only a person's own message may, or None: a helper's
    turn, or one no person's message started (a page's ask box, a routine, any wake)."""
    if helper:
        return HELPER_REFUSAL
    return None if human is True else PERSON_REFUSAL


def human_invocation(origin: str, attended: bool | None) -> bool:
    """Only a person's message or click carries a principal.

    Every wake, headless send and unknown future origin lacks a human principal,
    even when it retains a recorded owner whose current membership can be looked up.
    """
    return origin in HUMAN_MESSAGE_ORIGINS and attended is not False


def unattended_invocation(origin: str, attended: bool | None) -> bool:
    """Nobody waits on this turn: its caller says so, or, unsaid, a routine started it.

    Wakes always say. Decides the unattended tool rules and the unattended run limit alike.
    """
    return attended is False or (attended is None and origin == "routine")
