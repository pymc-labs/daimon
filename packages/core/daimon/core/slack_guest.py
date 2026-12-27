"""Whether a Slack user is a guest of the workspace: a multi-channel or single-channel guest."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def user_is_guest(user: Mapping[str, Any]) -> bool:
    """A Slack user object's two guest flags (`is_restricted`, `is_ultra_restricted`)."""
    return bool(user.get("is_restricted") or user.get("is_ultra_restricted"))
