"""Prevent ordinary tool shortcuts from granting a signed receiver write."""

from __future__ import annotations

import uuid
from enum import StrEnum

import structlog
from daimon.core.session_snapshot import canonical_json
from daimon_door import ToolKind, needs_exact_card

WRITE_CHECK_FIRST = "The change may already have been made. Check before asking again."
WRITE_ALREADY_DONE = "This change was already made."
REFUSE_ROOM_MENTION = "Please mention me once more in this thread so I can check the data."
REFUSE_SETUP_THREAD = "I can’t check the data in a setup thread. Please mention me in another one."
REFUSE_WRITE_NEEDS_PERSON = "Nothing changed. A person needs to request and confirm this in chat."
REFUSE_WRITE_RETRY = "Nothing changed. I couldn’t check access just now. Please try again shortly."

APPROVAL_ACCESS_CHANGED = (
    "Nothing changed. Your access or a rule changed after you approved. "
    "Ask an admin of this chat's Daimon if you still need it."
)
APPROVAL_EXPIRED = (
    "Nothing changed. The approval ran out before it could be sent. "
    "Ask for the change again to get a new card."
)
APPROVAL_ENDED = (
    "Nothing changed. This request ended before the change could be sent. Ask for the change again."
)


APPROVAL_UNAVAILABLE = (
    "I couldn’t send this change. Check whether it was saved before asking again."
)
NO_COMPANY_EMAIL = "unverified_company_email"

log = structlog.get_logger(__name__)

_APPROVAL_REFUSALS = {
    # Execution, receiver evidence and Discord admission.
    "unavailable": REFUSE_WRITE_RETRY,
    "synchronizing": REFUSE_WRITE_RETRY,
    "stale": REFUSE_WRITE_RETRY,
    "discord_access_unavailable": REFUSE_WRITE_RETRY,
    "proof_unverified": REFUSE_WRITE_RETRY,
    "access": APPROVAL_ACCESS_CHANGED,
    "changed": APPROVAL_ACCESS_CHANGED,
    "policy_denied": APPROVAL_ACCESS_CHANGED,
    "no_eligible_space": APPROVAL_ACCESS_CHANGED,
    "not_a_member": APPROVAL_ACCESS_CHANGED,
    "space_denied": APPROVAL_ACCESS_CHANGED,
    "not_internal": APPROVAL_ACCESS_CHANGED,
    "not_public": APPROVAL_ACCESS_CHANGED,
    "uncategorized": APPROVAL_ACCESS_CHANGED,
    "audience_changed": APPROVAL_ACCESS_CHANGED,
    "invoker_not_allowed": APPROVAL_ACCESS_CHANGED,
    "own_agents_only": APPROVAL_ACCESS_CHANGED,
    "runs_elsewhere": APPROVAL_ACCESS_CHANGED,
    "writers_none": APPROVAL_ACCESS_CHANGED,
    "denied": APPROVAL_ACCESS_CHANGED,
    "bot_refused": APPROVAL_ACCESS_CHANGED,
    # The DM delivery gate prefixes the authorization rule's denial.
    "delivery_agent_unbound": APPROVAL_ACCESS_CHANGED,
    "delivery_admin_required": APPROVAL_ACCESS_CHANGED,
    "delivery_agent_has_rule": APPROVAL_ACCESS_CHANGED,
    "delivery_agent_unresolved": APPROVAL_ACCESS_CHANGED,
    "delivery_audience_contained": APPROVAL_ACCESS_CHANGED,
    "delivery_client_requester": APPROVAL_ACCESS_CHANGED,
    "delivery_dm_recipient_not_requester": APPROVAL_ACCESS_CHANGED,
    "delivery_invoker_not_allowed": APPROVAL_ACCESS_CHANGED,
    "delivery_managed_agent": APPROVAL_ACCESS_CHANGED,
    "delivery_needs_approval": APPROVAL_ACCESS_CHANGED,
    "delivery_not_a_reader": APPROVAL_ACCESS_CHANGED,
    "delivery_not_owner": APPROVAL_ACCESS_CHANGED,
    "delivery_origin_required": APPROVAL_ACCESS_CHANGED,
    "delivery_outside_hold": APPROVAL_ACCESS_CHANGED,
    "delivery_own_agents_only": APPROVAL_ACCESS_CHANGED,
    "delivery_reach_latched": APPROVAL_ACCESS_CHANGED,
    "delivery_runs_elsewhere": APPROVAL_ACCESS_CHANGED,
    "delivery_sealed_channel": APPROVAL_ACCESS_CHANGED,
    "delivery_writers_none": APPROVAL_ACCESS_CHANGED,
    "claim_superseded": APPROVAL_ENDED,
    "invocation": APPROVAL_ENDED,
    "cancelled": APPROVAL_ENDED,
    "ended": APPROVAL_ENDED,
    "expired": APPROVAL_EXPIRED,
    # No more specific cause is established in these cases.
    "incapable": APPROVAL_UNAVAILABLE,
    "invalid": APPROVAL_UNAVAILABLE,
    "refused": APPROVAL_UNAVAILABLE,
    "unchanged": APPROVAL_UNAVAILABLE,
}


def approval_refusal_message(reason: str) -> str:
    """Explain a refused press or send once an approval is in play."""
    from daimon.core.caller_proof import REFUSE_UNVERIFIED_COMPANY_EMAIL
    from daimon.core.direct_messages import SEALED_SINCE_MESSAGE, private_delivery_refusal_message
    from daimon.core.door_teams import TEAM_LEFT
    from daimon.core.turn.notices import RefusalNouns, admission_refusal_text

    if reason in ("source_sealed", "dm_source_shared"):
        return f"Nothing changed. {SEALED_SINCE_MESSAGE}"
    if reason in ("delivery_access_revoked", "delivery_dm_grant", "delivery_outsider"):
        copy = private_delivery_refusal_message(reason)
        return f"Nothing changed. {copy} Ask an admin of this chat's Daimon if you still need it."
    if reason == "client_requester":
        copy = admission_refusal_text(reason, RefusalNouns.for_platform("discord", place="dm"))
        return f"Nothing changed. {copy}"
    if reason == NO_COMPANY_EMAIL:
        return REFUSE_UNVERIFIED_COMPANY_EMAIL
    if reason == "team_left":
        return TEAM_LEFT
    if reason in _APPROVAL_REFUSALS:
        return _APPROVAL_REFUSALS[reason]
    log.warning("door.unknown_approval_refusal", reason=reason)
    return APPROVAL_UNAVAILABLE


def approval_refusal_notices() -> frozenset[str]:
    """The copy an approval card may show after execution or admission is refused."""
    special = (
        "source_sealed",
        "dm_source_shared",
        "delivery_access_revoked",
        "delivery_dm_grant",
        "delivery_outsider",
        "client_requester",
        NO_COMPANY_EMAIL,
        "team_left",
    )
    return frozenset(
        (
            APPROVAL_UNAVAILABLE,
            *_APPROVAL_REFUSALS.values(),
            *map(approval_refusal_message, special),
        )
    )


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
