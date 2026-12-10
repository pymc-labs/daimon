"""The demo stack's commands: ``python -m daimon.testing.demo seed`` seeds the database (run it
again at will); ``python -m daimon.testing.demo converse`` runs the scripted conversation
against the booted server; ``python -m daimon.testing.demo prove``, on the host, runs the
copy's proof and then that conversation against the stack with its `data-worker` profile.
Exit status 0: every step held."""

from __future__ import annotations

import sys
from collections.abc import Sequence

from daimon.testing.demo.driver import main as drive
from daimon.testing.demo.seeding import main as seed

_USAGE = "usage: python -m daimon.testing.demo seed|converse|prove"


def run(argv: Sequence[str]) -> int:
    match argv:
        case ["seed"]:
            seed()
            return 0
        case ["converse" | "prove" as command]:
            return drive(command)
        case _:
            print(_USAGE, file=sys.stderr)
            return 2


sys.exit(run(sys.argv[1:]))
