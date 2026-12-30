"""Executable record: message triggers and reactions are Discord's alone.

A `message` trigger starts a workflow from any message in a channel, whether or not it tags
Daimon. Discord sends its bot every message in the channels it can read. Slack and Teams send
theirs only what tags it unless the app asks for more access, and who is away is read from
rooms only Discord's facts describe. `deliver.react` puts an emoji on that message, and only
Discord's workflow poster sends one. If another platform gains either, update this record.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from daimon.core.features.registry import FEATURES
from daimon.core.workflows.validate import validate_document

_ADAPTERS = Path(__file__).resolve().parents[2] / "packages/adapters"
_SPEC: dict[str, Any] = {
    "schema": "daimon.workflow/v1",
    "name": "Turtle",
    "triggers": [{"id": "seen", "kind": "message", "match": "message.text == 'hi'"}],
    "start": "react",
    "nodes": {"react": {"kind": "finish", "deliver": {"to": "origin", "react": "\N{TURTLE}"}}},
}


def test_the_feature_and_its_listener_are_discords_alone() -> None:
    assert FEATURES["workflow_messages"].platforms == frozenset({"discord"})
    users = {
        path.relative_to(_ADAPTERS).parts[0]
        for path in _ADAPTERS.glob("*/daimon/**/*.py")
        if "record_message(" in path.read_text() or "post.reaction" in path.read_text()
    }
    assert users == {"discord"}, "another platform listens or reacts: update this record"


@pytest.mark.parametrize(
    ("platform", "refused"), [("discord", 0), ("slack", 2), ("teams", 2), ("web", 2)]
)
def test_publishing_either_elsewhere_is_refused(platform: str, refused: int) -> None:
    errors = [p.code for p in validate_document(_SPEC, None, platform=platform).errors]
    assert errors == ["platform_limit"] * refused, platform
