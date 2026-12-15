"""`daimon spaces` and `daimon cutover` are filled from their own modules and stay hidden
until they have commands.

Deliberate difference: unlike the staged switches' tools, routes and loops, these groups are
not gated on a switch. An operator stages and checks Spaces, and runs the one-time copy, while
the switches are still Off or Report only; a gate would block the steps that come before On.
"""

from __future__ import annotations

import re

from daimon.adapters.cli.commands.cutover import cutover_app
from daimon.adapters.cli.commands.spaces import spaces_app
from daimon.adapters.cli.main import app
from typer.testing import CliRunner

UNGATED = {
    "spaces": "staged and checked before the spaces switch is On",
    "cutover": "the one-time copy runs before the switches are On",
}


def test_the_staged_groups_are_registered_hidden_and_not_gated() -> None:
    groups = {group.name: group for group in app.registered_groups}
    assert groups["spaces"].typer_instance is spaces_app
    assert groups["cutover"].typer_instance is cutover_app
    assert set(UNGATED) == {"spaces", "cutover"}
    for name in UNGATED:
        assert groups[name].typer_instance.info.hidden, name  # pyright: ignore[reportOptionalMemberAccess]
    shown = CliRunner().invoke(app, ["--help"]).output
    assert not re.search(r"^\W*(spaces|cutover)\s", shown, re.MULTILINE), "no help row"
    assert "See, check and apply" in CliRunner().invoke(app, ["spaces", "--help"]).output
