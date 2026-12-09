"""The demo chat as a booted stack: a seed of the test world in two workspaces, a scripted model
and operator, and the driver that sends the model's calls to the real servers and runs the
operator's `daimon` commands. Product code never imports it; only the demo stack
(`compose.demo.yml`, through ``python -m daimon.testing.demo``) and its tests run it."""

from daimon.testing.demo.checks import CallFailed
from daimon.testing.demo.driver import Stack, converse
from daimon.testing.demo.model import (
    DEFAULT_SCRIPT,
    OWN_DM,
    Operator,
    ReceiptCheck,
    Script,
    Server,
    Turn,
)
from daimon.testing.demo.seeding import (
    FRESH_FOR,
    LOGIN,
    PREFIX_ENV,
    WORKSPACES,
    ReadChat,
    Seeded,
    seed,
)

__all__ = [
    "DEFAULT_SCRIPT",
    "FRESH_FOR",
    "LOGIN",
    "OWN_DM",
    "PREFIX_ENV",
    "WORKSPACES",
    "CallFailed",
    "Operator",
    "ReadChat",
    "ReceiptCheck",
    "Script",
    "Seeded",
    "Server",
    "Stack",
    "Turn",
    "converse",
    "seed",
]
