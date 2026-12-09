"""The demo chat as a booted stack: a seed of the test world, a scripted model and the driver
that sends its calls to the real server. Product code never imports it; only the demo stack
(`compose.demo.yml`, through ``python -m daimon.testing.demo``) and its tests run it."""

from daimon.testing.demo.driver import CallFailed, converse
from daimon.testing.demo.model import DEFAULT_SCRIPT, OWN_DM, Script
from daimon.testing.demo.seeding import FRESH_FOR, LOGIN, PREFIX_ENV, ReadChat, Seeded, seed

__all__ = [
    "DEFAULT_SCRIPT",
    "FRESH_FOR",
    "LOGIN",
    "OWN_DM",
    "PREFIX_ENV",
    "CallFailed",
    "ReadChat",
    "Script",
    "Seeded",
    "converse",
    "seed",
]
