"""GitHub access requests: where they are offered."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Literal
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.mcp.tools import github_requests as requests_module
from daimon.core.stores.domain import Role

from ..harness import auth_identity


@pytest.mark.parametrize("platform", ("teams", "web"))
async def test_without_link_button_points_to_an_admin(
    monkeypatch: pytest.MonkeyPatch,
    platform: Literal["teams", "web"],
) -> None:
    """Teams and web have no personal GitHub link button yet."""
    origin = SimpleNamespace(platform=platform, helper_of=None)
    monkeypatch.setattr(requests_module, "require_turn_origin", AsyncMock(return_value=origin))
    auth = auth_identity(
        uuid.uuid4(), uuid.uuid4(), role=Role.USER, platform=platform, platform_user_id="member"
    )
    result = await requests_module.request_github_access_impl(
        SimpleNamespace(),  # type: ignore[arg-type]
        auth,
        origin_context_id=str(uuid.uuid4()),
        repo_name="owner/repo",
        required_ability="write",
        remaining_work="Review the open pull request",
    )
    assert result.status == "unavailable", "this path should not queue an admin request"
    assert result.message == "Ask an admin to connect your GitHub username."
    assert "Discord" not in result.message and "Slack" not in result.message, (
        "a Teams user should not be sent to another platform"
    )
