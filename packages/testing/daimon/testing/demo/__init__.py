"""The demo chat as a booted stack: a seed of the test world, a scripted model and the driver
that sends its calls to the real server, with the copy's proof: a Discord server copied from the
stand-in through the worker and read. Product code never imports it; only the demo stack
(`compose.demo.yml`, through ``python -m daimon.testing.demo``) and its tests run it."""

from daimon.testing.demo.copy_side import CopySideFailed, WorkerControl
from daimon.testing.demo.driver import OPERATOR_SETTINGS, CallFailed, CopyStack, Stack, converse
from daimon.testing.demo.model import DEFAULT_SCRIPT, OWN_DM, PROOF_SCRIPT, Script
from daimon.testing.demo.seeding import (
    COPY_GUILD,
    FRESH_FOR,
    LOGIN,
    PREFIX_ENV,
    SECOND_GUILD,
    ReadChat,
    Seeded,
    seed,
)

__all__ = [
    "COPY_GUILD",
    "DEFAULT_SCRIPT",
    "FRESH_FOR",
    "LOGIN",
    "OPERATOR_SETTINGS",
    "OWN_DM",
    "PREFIX_ENV",
    "PROOF_SCRIPT",
    "SECOND_GUILD",
    "CallFailed",
    "CopySideFailed",
    "CopyStack",
    "ReadChat",
    "Script",
    "Seeded",
    "Stack",
    "WorkerControl",
    "converse",
    "seed",
]
