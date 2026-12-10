"""Server history as a booted stack: a seed of the test world in its workspaces, a scripted model
and operator, and the driver that sends the model's calls to the real servers and runs the
operator's commands, with the copy's proof: a Discord server copied from the stand-in through
the worker and read. Product code never imports it; only the demo stack
(`compose.demo.yml`, through ``python -m daimon.testing.demo``) and its tests run it."""

from daimon.testing.demo.checks import CallFailed
from daimon.testing.demo.copy_side import CopySideFailed, WorkerControl
from daimon.testing.demo.driver import (
    OPERATOR_SETTINGS,
    Conversation,
    CopyStack,
    Refusal,
    Stack,
    converse,
)
from daimon.testing.demo.model import (
    DEFAULT_SCRIPT,
    OWN_DM,
    PROOF_SCRIPT,
    Absent,
    Operator,
    ReceiptCheck,
    Script,
    Server,
    Step,
    Turn,
)
from daimon.testing.demo.seeding import (
    COPY_GUILD,
    DEMO_OFF_GUILD,
    FRESH_FOR,
    LOGIN,
    PREFIX_ENV,
    WORKSPACES,
    ReadChat,
    Seeded,
    seed,
)

__all__ = [
    "COPY_GUILD",
    "DEFAULT_SCRIPT",
    "DEMO_OFF_GUILD",
    "FRESH_FOR",
    "LOGIN",
    "OPERATOR_SETTINGS",
    "OWN_DM",
    "PREFIX_ENV",
    "PROOF_SCRIPT",
    "WORKSPACES",
    "Absent",
    "CallFailed",
    "Conversation",
    "CopySideFailed",
    "CopyStack",
    "Operator",
    "ReadChat",
    "ReceiptCheck",
    "Refusal",
    "Script",
    "Seeded",
    "Server",
    "Stack",
    "Step",
    "Turn",
    "WorkerControl",
    "converse",
    "seed",
]
