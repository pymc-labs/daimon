"""The pytest runs in a workflow step's shell text, for the tests that hold CI to its rules
(`test_ci_plan.py`, `test_ci_workflow_contract.py`)."""

from __future__ import annotations

import re
import shlex

#: A pytest run in a step: `uv run [--with X] pytest` or `python -m pytest`, up to the end of
#: its shell command.
_PYTEST_RUN = re.compile(r"(?:\buv run(?: --with \S+)* pytest|-m pytest)\b[^&;\n]*")
#: The pytest options the workflows pass whose value is the next word.
_TAKES_A_VALUE = frozenset({"-c", "-k", "-m", "-n", "-o", "-p", "--rootdir", "--dist"})


def pytest_runs(run: str) -> list[str]:
    """Every pytest run in a step's shell text, its continued lines joined."""
    return _PYTEST_RUN.findall(run.replace("\\\n", " "))


def pytest_targets(command: str) -> list[str]:
    """The paths a pytest run names: its words after `pytest` that are neither an option nor
    an option's value."""
    try:
        words = shlex.split(command)
    except ValueError:  # a quote the run's own text does not close
        words = [word.strip("\"'") for word in command.split()]
    targets: list[str] = []
    skip = False
    for word in words[words.index("pytest") + 1 :]:
        if skip:
            skip = False
        elif word.startswith("-"):
            skip = word in _TAKES_A_VALUE
        else:
            targets.append(word)
    return targets
