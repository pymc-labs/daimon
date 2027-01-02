"""Where this turn's work is made: its agent, its Space and its credential's hold."""

from __future__ import annotations

from typing import TYPE_CHECKING

from daimon.core.mcp_hold import hold_key
from daimon.core.who_answers import HoldRecord, Origin, hold_record
from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission
    from daimon.core.turn_hold import TurnHold


def mounts_caller_credential(admission: Admission) -> bool:
    """Whether the turn's conversation is given a Daimon credential of its asker.

    Every per-caller one is. A shared thread has no one caller to mint for, except where each
    asker brings their own: always on a self-hosted agent, and on an agent's own copy at a
    provider that runs those in shared threads (OpenAI).
    """
    from daimon.core.turn.runtimes import shares_agent_threads

    if admission.shared_owner is None:
        return True
    revision = admission.backend_revision
    return revision is not None and (
        revision.profile == SELFHOSTED_LOOP.profile_id
        or (admission.backend_revision_origin == "agent" and shares_agent_threads(revision.profile))
    )


def credential_hold(admission: Admission) -> TurnHold | None:
    """The hold of the Daimon credential the turn's conversation is given; None for no hold.

    The credential is minted with this answer, and the conversation records it."""
    return admission.hold if mounts_caller_credential(admission) else None


def credential_hold_record(admission: Admission) -> HoldRecord:
    """`credential_hold`, as a hosted conversation's binding records it (`HOLD_REF`)."""
    return hold_record(hold_key(credential_hold(admission)))


def origin_now(admission: Admission, space: str | None) -> Origin:
    """The turn's side of every carry decision, and what its conversation records."""
    return Origin(
        agent=admission.agent.id,
        space=space,
        hold=credential_hold_record(admission),
    )
