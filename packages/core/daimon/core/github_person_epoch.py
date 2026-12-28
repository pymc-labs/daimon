"""The switch-on under which an agent's current conversations were made."""

from __future__ import annotations

from daimon.core.stores.github_person_epoch import (
    PersonMode,
    has_person_access_epoch,
    lock_person_access_epoch,
    person_access_epoch,
)

__all__ = (
    "PersonMode",
    "has_person_access_epoch",
    "lock_person_access_epoch",
    "person_access_epoch",
    "stale_for_person_access",
)


def stale_for_person_access(recorded_epoch: str | None, current_epoch: str | None) -> bool:
    """An On conversation may continue only under the switch-on it recorded."""
    return current_epoch is not None and recorded_epoch != current_epoch
