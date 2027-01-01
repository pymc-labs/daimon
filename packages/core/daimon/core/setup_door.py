"""Who the set-up panel opens for, from the one read of the person asking. Pure.

Every set-up action is refused to a person from outside the team (`core.authz`), so the panel
is not shown to them at all. The caller settles an admin first: an admin may always set up.
"""

from __future__ import annotations

from typing import Final

from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.who_answers import Person

OUTSIDE_PERSON_TEXT: Final = (
    "Set-up is for this server's team.\n\nTo see which agent answers you here, use /here."
)


def setup_door_refusal(person: Person) -> str | None:
    """What a person the panel does not open for is told; None lets them in.

    `person` is `resolve_asking_person`'s: outside the team only where outside people are held.
    """
    if person.internal is None:
        return admission_refusal_text(
            "membership_unavailable", RefusalNouns.for_platform("discord")
        )
    return None if person.internal else OUTSIDE_PERSON_TEXT
