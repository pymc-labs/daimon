"""The tools `daimon.adapters.mcp.tools.agent_chat` registers.

Six of them (`ask`, `await_turn`, `continue_turn`, `list_events`, `list_my_sessions` and
`start_turn`) are also registered by the hub (`tools/hub.py`) under the same names, through
the same internals; one description covers both.
"""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_my_session",
        "ask",
        "await_turn",
        "cancel_turn",
        "continue_turn",
        "deliver_turn_charts",
        "describe_agent",
        "get_my_session",
        "get_turn_cost",
        "list_events",
        "list_my_sessions",
        "start_turn",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_archive_my_session_impl` -> `archive_session_record` and the session's relay vaults.
    Described(
        tool=ToolDecl(
            "archive_my_session",
            "Close a finished conversation with an agent.",
            OpDecl("write", "archive_my_session", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="live"),
    ),
    # `_ask_impl` starts or continues a turn (`_send_billed`), then `_delivered_reply` ->
    # `deliver_hosted_charts` writes its charts to the artifact store behind time-limited
    # links whoever holds them can open, where that store is set up.
    Described(
        tool=ToolDecl(
            "ask",
            "Ask an agent one question and wait for its answer and charts.",
            OpDecl("publish", "ask", NOT_UNDOABLE, destination="anyone"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="turn", hub_exempt=True),
    ),
    # `_await_turn_impl`: resumes a turn paused with nobody answering (`_continue_turn_impl`),
    # and on its end `_delivered_reply` puts its charts behind links, as `ask` does.
    Described(
        tool=ToolDecl(
            "await_turn",
            "Wait for an agent's reply in a conversation, keeping a stopped reply going.",
            OpDecl("publish", "await_turn", NOT_UNDOABLE, destination="anyone"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="turn", hub_exempt=True),
    ),
    # `_cancel_turn_impl` -> `send_session_events` with `user.interrupt`.
    Described(
        tool=ToolDecl(
            "cancel_turn",
            "Stop an agent's reply that is still running.",
            OpDecl("write", "cancel_turn", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="turn"),
    ),
    # `_continue_turn_impl` -> `_send_billed`: a new message in the caller's own session.
    Described(
        tool=ToolDecl(
            "continue_turn",
            "Send a follow-up message to an agent in one of your conversations.",
            OpDecl("write", "continue_turn", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="turn", hub_exempt=True),
    ),
    # `_deliver_turn_charts_impl` -> `_delivered_reply` -> `deliver_hosted_charts`.
    Described(
        tool=ToolDecl(
            "deliver_turn_charts",
            "Get an agent's last answer with its charts, as images and links.",
            OpDecl("publish", "deliver_turn_charts", NOT_UNDOABLE, destination="anyone"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="live"),
    ),
    Described(
        tool=ToolDecl(
            "describe_agent",
            "Describe the agent this connection talks to.",
            OpDecl("read", "describe_agent"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "get_my_session",
            "Check where one of your conversations with an agent stands.",
            OpDecl("read", "get_my_session"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "get_turn_cost",
            "Tell what one finished reply cost.",
            OpDecl("read", "get_turn_cost"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_events",
            "Read what was said in one of your conversations with an agent.",
            OpDecl("read", "list_events"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="reads", hub_exempt=True),
    ),
    Described(
        tool=ToolDecl(
            "list_my_sessions",
            "List your conversations with an agent.",
            OpDecl("read", "list_my_sessions"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="reads", hub_exempt=True),
    ),
    # `_start_turn_impl`: a new session of the caller's, then `_send_billed`.
    Described(
        tool=ToolDecl(
            "start_turn",
            "Start a new conversation with an agent.",
            OpDecl("write", "start_turn", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_chat",
        today=Today(sealed_exempt="turn", hub_exempt=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
