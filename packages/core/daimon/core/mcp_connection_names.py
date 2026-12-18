"""The name rule shared by interactive connection writers."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final

from daimon.core.errors import DaimonError

DOOR_CONNECTION_REFUSAL: Final = "This connection isn’t ready yet. Nothing was changed."


class DoorConnectionRefused(DaimonError):
    """A new or repointed attachment uses a reserved connection name."""


def adds_or_repoints_door(
    existing: Iterable[tuple[str, str]],
    resulting: Iterable[tuple[str, str]],
    door_names: frozenset[str],
) -> bool:
    if not door_names:
        return False
    previous = set(existing)
    return any(name in door_names for name, url in resulting if (name, url) not in previous)
