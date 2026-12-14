"""The fake recorder's argument check refuses what the recorder's declared schema refuses."""

from __future__ import annotations

import pytest
from daimon.testing.recorder_tools import refused_arguments


@pytest.mark.parametrize(
    ("tool", "arguments", "refused"),
    [
        ("get_meeting", {"videoId": "m1"}, False),
        ("get_meeting", {"id": "m1"}, True),
        ("get_meeting", {"videoId": "m1", "id": "m1"}, True),
        ("list_meetings", {"pageNumber": 1, "pageSize": 16}, False),
        ("list_meetings", {"pageNumber": 1, "pageSize": 17}, True),
        ("list_meetings", {"page": 1}, True),
        ("list_collections", {}, False),
        ("get_workspace", {}, True),
        ("get_current_user", {}, False),
        ("delete_meeting", {}, True),
    ],
)
def test_a_call_is_answered_only_with_its_declared_arguments(
    tool: str, arguments: dict[str, object], refused: bool
) -> None:
    assert (refused_arguments(tool, arguments) is not None) is refused
