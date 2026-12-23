"""The public switch-day page: every command parses, and the steps keep their order."""

from __future__ import annotations

import shlex
from pathlib import Path
from string import Template

import click
import typer.main
from daimon.adapters.cli.main import app

DOCUMENT = Path(__file__).resolve().parents[5] / "docs" / "switch-day.md"

VALUES = {
    "TENANT": "a395dcd5-0192-4856-8426-af77d4d93020",
    "RUN": "0b7c5a0e-6f0f-4c39-9a51-3a2f3f1f7d11",
    "RECEIVER": "records",
    "SOURCE": "old-records",
    "BASE": "1:1234567890abcdef:1234567890abcdef",
    "APPROVER": "operator",
    "TOOLS": "reviewed.json",
    "POLICY": "policy.yaml",
    "CONVERTED": "converted.yaml",
    "NAMES": "names.json",
    "LINKS": "links.json",
    "ROOM_ID": "1300000000000000031",
    "PINNED_AGENT": "assistant",
    "COPY": "swap-server-records.json",
}

SWAP = 'daimon cutover swap-server --from "$SOURCE" --to "$RECEIVER" --names "$NAMES"'
CONFIG = 'daimon config --tenant "$TENANT"'
ROOM_SCOPE = '--scope "channel:$ROOM_ID"'
GET_PIN = f"{CONFIG} get {ROOM_SCOPE}"
STEPS = {
    "registration": ('daimon mcp identity-check-tools "$RECEIVER" "$TOOLS"',),
    "convert": ("daimon spaces convert ",),
    "report-only": ('daimon features set spaces shadow --tenant "$TENANT"',),
    "check-policy": ("daimon spaces check ",),
    "announce": (),
    "stop": (),
    "backup": (),
    "exports": (),
    "apply-policy": (
        GET_PIN,
        'daimon agents --tenant "$TENANT" tool-rules list "$PINNED_AGENT"',
        f"{CONFIG} unset agent_name {ROOM_SCOPE}",
        "daimon spaces apply ",
        f'{CONFIG} set "agent_name=$PINNED_AGENT" {ROOM_SCOPE}',
        GET_PIN,
        "daimon spaces check ",
    ),
    "enable-spaces": ("daimon features set spaces on ",),
    "preview": (f"{SWAP} --dry-run",),
    "apply-swap": (SWAP,),
    "scan": ("daimon cutover reword scan ",),
    "reword": ("daimon cutover reword install ",),
    "import-links": ("daimon cutover links import ",),
    "start": (),
    "check": (),
    "finish-reword": ('daimon cutover reword install --tenant "$TENANT" --run "$RUN"',),
    "retire": (),
    "undo": (
        'daimon cutover swap-server --restore "$COPY"',
        'daimon sessions start-fresh --tenant "$TENANT"',
    ),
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


def _parse(line: str) -> None:
    words = [Template(word).substitute(VALUES) for word in shlex.split(line)]
    name = words.pop(0)
    assert name == "daimon"
    command: click.Command = typer.main.get_command(app)
    parent = None
    while True:
        context = command.make_context(name, words, parent=parent)
        if not isinstance(command, click.Group):
            assert not context.args, line
            return
        # Click keeps the subcommand token apart from its remaining arguments.
        name, child, words = command.resolve_command(
            context, [*context._protected_args, *context.args]
        )
        assert name is not None and child is not None, line
        command, parent = child, context


def test_switch_day_commands_resolve_with_their_arguments() -> None:
    for lines in _commands().values():
        for line in lines:
            _parse(line)


def test_switch_day_steps_keep_their_order() -> None:
    found = _commands()
    assert tuple(found) == tuple(STEPS)
    for step, expected in STEPS.items():
        assert len(found[step]) == len(expected), step
        for line, prefix in zip(found[step], expected, strict=True):
            assert line.startswith(prefix) if prefix.endswith(" ") else line == prefix
