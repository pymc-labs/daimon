"""Prevent ordinary tool shortcuts from granting a signed receiver write."""

from __future__ import annotations

import uuid
from enum import StrEnum

from daimon.core.session_snapshot import canonical_json
from daimon_door import ToolKind, needs_exact_card

WRITE_CHECK_FIRST = "The change may already have been made. Check before asking again."
WRITE_ALREADY_DONE = "This change was already made."
REFUSE_ROOM_MENTION = "Please mention me once more in this thread so I can check the data."
REFUSE_WRITE_NEEDS_PERSON = "Nothing changed. A person needs to request and confirm this in chat."
REFUSE_WRITE_RETRY = "Nothing changed. I couldn’t check access just now. Please try again shortly."

_RUN = uuid.UUID("4124b746-bdf5-4cfd-a310-394a28b73487")
_PROOF = uuid.UUID("ca9ad029-f598-4d55-95ca-7ca2b92dbbf0")


def run_id(tenant: uuid.UUID, guild: str, parent: str, thread: str, message: str) -> uuid.UUID:
    return uuid.uuid5(_RUN, canonical_json([str(tenant), guild, parent, thread, message]))


def decision_id(provider_session: str, tool_use: str) -> str:
    return canonical_json(["managed_agents", provider_session, tool_use])


def proof_id(tenant: uuid.UUID, run: uuid.UUID, decision: str) -> uuid.UUID:
    return uuid.uuid5(_PROOF, canonical_json([str(tenant), str(run), decision]))


class Decision(StrEnum):
    ORDINARY = "ordinary"
    REFUSE = "refuse"
    UNDECLARED = "undeclared"
    READ = "read"
    ASK = "ask"
    AUTOMATIC_UNAVAILABLE = "automatic_unavailable"


def decide(
    *,
    reserved: bool,
    verified: bool,
    declared: ToolKind | None,
    denied: bool,
    read_only: bool,
    explicit_ask: bool,
    operator_write: bool,
    attended_write: bool,
    automatic: bool,
) -> Decision:
    """Apply policy to collected facts. Incomplete facts must set `verified=False`."""
    if not reserved:
        return Decision.ORDINARY
    if not verified:
        return Decision.REFUSE
    if declared is None:
        return Decision.UNDECLARED
    if denied or (read_only and declared != "read"):
        return Decision.REFUSE
    if declared == "read":
        return Decision.REFUSE if explicit_ask or operator_write else Decision.READ
    if not needs_exact_card(declared) or not attended_write:
        return Decision.REFUSE
    if declared == "needs_a_person" or explicit_ask:
        return Decision.ASK
    if automatic:
        return Decision.AUTOMATIC_UNAVAILABLE
    return Decision.ASK
