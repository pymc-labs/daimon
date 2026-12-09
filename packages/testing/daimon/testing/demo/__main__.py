"""The demo stack's two commands: ``python -m daimon.testing.demo seed`` seeds the database (run
it again at will), and ``python -m daimon.testing.demo converse`` runs the scripted
conversation against the booted server (exit status 0: every call held)."""

from __future__ import annotations

import sys
from collections.abc import Sequence

from daimon.testing.demo.driver import main as converse
from daimon.testing.demo.seeding import main as seed

_USAGE = "usage: python -m daimon.testing.demo seed|converse"


def run(argv: Sequence[str]) -> int:
    match argv:
        case ["seed"]:
            seed()
            return 0
        case ["converse"]:
            return converse()
        case _:
            print(_USAGE, file=sys.stderr)
            return 2


sys.exit(run(sys.argv[1:]))
