"""The tools `daimon.adapters.mcp.tools.agents` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_agent",
        "attach_mcp_server",
        "create_agent",
        "fork_agent",
        "get_agent",
        "list_agents",
        "request_agent_backend_switch",
        "set_agent_backend",
        "set_agent_builtin_tool",
        "update_agent",
    }
)
"""Every tool of this family, as the built servers register them."""


_BACKEND_SWITCH_CONFIRM = OpDecl(
    "configure",
    "request_agent_backend_switch_confirm",
    NOT_UNDOABLE,
    destination="target",
    opens_access=True,
)
_BUILTIN_ON = OpDecl(
    "configure", "set_agent_builtin_tool_on", NOT_UNDOABLE, destination="target", opens_access=True
)


def _pick_backend_switch(args: Args) -> str:
    """`expected_revision` is what asks for the card and moves the agent to another
    provider (`provider_move_applies`, `confirming=expected_revision is not None`)."""
    return "preview" if args.get("expected_revision") is None else "confirm"


def _pick_builtin_tool(args: Args) -> str:
    """`enabled` false turns the built-in off; true, or left out, turns it on."""
    return "off" if args.get("enabled") is False else "on"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "archive_agent",
            "Delete an agent and stop it answering in the channels that used it.",
            OpDecl(
                "configure", "archive_agent", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="agents",
    ),
    Described(
        tool=ToolDecl(
            "attach_mcp_server",
            "Connect an agent to an outside service that needs no key.",
            OpDecl(
                "configure",
                "attach_mcp_server",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="agents",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "create_agent",
            "Create a new agent with its own instructions, model and tools.",
            OpDecl(
                "configure", "create_agent", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="agents",
        today=Today(sealed_exempt="new"),
    ),
    Described(
        tool=ToolDecl(
            "fork_agent",
            "Make an editable copy of an agent under a new name, owned by whoever made it.",
            OpDecl(
                "configure", "fork_agent", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="agents",
        today=Today(sealed_exempt="new"),
    ),
    Described(
        tool=ToolDecl(
            "get_agent",
            "Show what an agent can reach: its services, skills and instructions.",
            OpDecl("read", "get_agent"),
        ),
        family="agents",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_agents",
            "List the agents you can see here and who owns each.",
            OpDecl("read", "list_agents"),
        ),
        family="agents",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "request_agent_backend_switch",
            "Move an agent to another company's model, after the person confirms.",
            _BACKEND_SWITCH_CONFIRM,
        ),
        family="agents",
        today=Today(confirming="expected_revision", card="provider_move"),
        parts=(
            Part(
                "preview",
                OpDecl(
                    "configure",
                    "request_agent_backend_switch_preview",
                    NOT_UNDOABLE,
                    destination="target",
                ),
            ),
            Part("confirm", _BACKEND_SWITCH_CONFIRM),
        ),
        pick=_pick_backend_switch,
        samples=({}, {"expected_revision": 4}, {"expected_revision": None}),
    ),
    Described(
        tool=ToolDecl(
            "set_agent_backend",
            "Change which company's model an agent runs on.",
            OpDecl(
                "configure",
                "set_agent_backend",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="agents",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "set_agent_builtin_tool",
            "Switch one of an agent's built-in abilities, like web search, on or off.",
            _BUILTIN_ON,
        ),
        family="agents",
        parts=(
            Part(
                "off",
                OpDecl(
                    "configure", "set_agent_builtin_tool_off", NOT_UNDOABLE, destination="target"
                ),
            ),
            Part("on", _BUILTIN_ON),
        ),
        pick=_pick_builtin_tool,
        samples=({"enabled": False}, {"enabled": True}, {}),
    ),
    Described(
        tool=ToolDecl(
            "update_agent",
            "Change an agent's instructions, model, skills or connected services.",
            OpDecl(
                "configure", "update_agent", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="agents",
        today=Today(setter=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
