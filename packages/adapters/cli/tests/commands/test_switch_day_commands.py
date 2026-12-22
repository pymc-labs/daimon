"""The public switch-day page: every command parses, and the steps keep their order."""

from __future__ import annotations

import shlex
from pathlib import Path

import click
import typer.main
from daimon.adapters.cli.main import app

DOCUMENT = Path(__file__).resolve().parents[5] / "docs" / "switch-day.md"

VALUES = {
    "$TENANT": "a395dcd5-0192-4856-8426-af77d4d93020",
    "$RUN": "0b7c5a0e-6f0f-4c39-9a51-3a2f3f1f7d11",
    "$RECEIVER": "records",
    "$SOURCE": "old-records",
    "$BASE": "1:1234567890abcdef:1234567890abcdef",
    "$APPROVER": "operator",
    "$TOOLS": "reviewed.json",
    "$POLICY": "policy.yaml",
    "$CONVERTED": "converted.yaml",
    "$NAMES": "names.json",
    "$LINKS": "links.json",
    "$COPY": "swap-server-records.json",
}

SWAP = 'daimon cutover swap-server --from "$SOURCE" --to "$RECEIVER" --names "$NAMES"'
STEPS = {
    "registration": 'daimon mcp identity-check-tools "$RECEIVER" "$TOOLS"',
    "convert": "daimon spaces convert ",
    "report-only": 'daimon features set spaces shadow --tenant "$TENANT"',
    "check-policy": "daimon spaces check ",
    "announce": None,
    "stop": None,
    "backup": None,
    "exports": None,
    "apply-policy": "daimon spaces apply ",
    "enable-spaces": "daimon features set spaces on ",
    "preview": f"{SWAP} --dry-run",
    "apply-swap": SWAP,
    "scan": "daimon cutover reword scan ",
    "reword": "daimon cutover reword install ",
    "import-links": "daimon cutover links import ",
    "start": None,
    "check": None,
    "finish-reword": 'daimon cutover reword install --tenant "$TENANT" --run "$RUN"',
    "retire": None,
    "undo": 'daimon cutover swap-server --restore "$COPY"',
}


def _commands() -> dict[str, list[str]]:
    """Each marked step's command lines, in the page's order."""
    found: dict[str, list[str]] = {}
    step = ""
    fenced = False
    for line in DOCUMENT.read_text(encoding="utf-8").splitlines():
        if line.startswith("<!-- step "):
            step = line.removeprefix("<!-- step ").removesuffix(" -->")
            found[step] = []
        elif line.startswith("```"):
            fenced = not fenced
        elif fenced:
            found[step].append(line)
    return found


def _parse(line: str) -> click.Context:
    words = [VALUES.get(word, word) for word in shlex.split(line)]
    assert words.pop(0) == "daimon"
    command: click.Command = typer.main.get_command(app)
    while isinstance(command, click.Group):
        child = command.get_command(click.Context(command), words.pop(0))
        assert child is not None, line
        command = child
    context = command.make_context(line, words)
    assert not context.args, line
    return context


def test_switch_day_commands_resolve_with_their_arguments() -> None:
    lines = [line for commands in _commands().values() for line in commands]
    assert len(lines) == 13
    for line in lines:
        assert not any("$" in str(value) for value in _parse(line).params.values()), line


def test_switch_day_steps_keep_their_order() -> None:
    found = _commands()
    assert tuple(found) == tuple(STEPS)
    for step, expected in STEPS.items():
        assert len(found[step]) == (expected is not None), step
        if expected is not None:
            line = found[step][0]
            assert line.startswith(expected) if expected.endswith(" ") else line == expected
