"""Private jobs are a deliberate Discord-only path until other chat apps can deliver them.

Slack and Teams can save shared jobs, but neither can deliver a private job to its
owner's private chat. The service and store use this one platform refusal.
"""

from __future__ import annotations

from pathlib import Path

from daimon.core.private_job_words import private_platform_refusal
from daimon.core.routine_service import DM_PLATFORMS


def test_private_job_delivery_is_available_only_in_discord() -> None:
    assert "discord" in DM_PLATFORMS and len(DM_PLATFORMS) == 1
    assert private_platform_refusal("discord") is None
    for platform in ("slack", "teams"):
        assert private_platform_refusal(platform) == (
            "This chat app cannot deliver a private job to your private chat. "
            "Make it a shared job here."
        )


def test_routines_page_preserves_the_shared_owner_chat_room_exception() -> None:
    page = (Path(__file__).resolve().parents[2] / "docs/routines.md").read_text()
    assert (
        "A shared job reporting to its owner's private chat can still read a room limited "
        "automatically if the owner can open it."
    ) in page
    assert "A room an admin restricted needs a private job." in page
