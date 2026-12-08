"""The tools `daimon.adapters.mcp.tools.watches` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_watch",
        "delete_watch",
        "list_watches",
        "pause_watch",
        "preview_watch_edit",
        "resume_watch",
        "rotate_watch_key",
        "show_watch",
        "update_watch",
    }
)
"""Every tool of this family, as the built servers register them."""


# `register_poll_watch` / `register_mcp_poll_watch`: a watch that reads a listed tool on a
# schedule and wakes the agent to report in this thread, the owner's DM or a new thread.
_POLL: Final = OpDecl("write", "create_watch_poll", NOT_UNDOABLE, destination="target")
# `create_callback_watch`: `register_callback_watch` mints a secret link, DMed to the owner;
# anyone holding it can wake the watch with a POST.
_CALLBACK: Final = OpDecl(
    "write", "create_watch_callback", NOT_UNDOABLE, destination="anyone", opens_access=True
)


def pick(args: Args) -> str:
    """`poll` only for a call that says so; any other source, or none, is the callback."""
    return "poll" if args.get("source") == "poll" else "callback"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "create_watch",
            "Set up a watch that checks something on a schedule, or wakes on posts to a "
            "private link, and reports back.",
            _CALLBACK,
        ),
        family="watches",
        today=Today(
            confirming="source", card="watch", skip="watch_approval", sealed_exempt="scheduled"
        ),
        parts=(Part("poll", _POLL), Part("callback", _CALLBACK)),
        pick=pick,
        samples=({"source": "poll"}, {"source": "callback"}, {}),
        feature="watches",
    ),
    # `manage_watch_impl(action="delete")` -> `watches.delete_watch`.
    Described(
        tool=ToolDecl(
            "delete_watch",
            "Delete a watch and what it kept.",
            OpDecl("write", "delete_watch", NOT_UNDOABLE, destination="target"),
        ),
        family="watches",
        today=Today(sealed_exempt="scheduled"),
        feature="watches",
    ),
    Described(
        tool=ToolDecl(
            "list_watches",
            "List your watches, or every watch for an admin.",
            OpDecl("read", "list_watches"),
        ),
        family="watches",
        today=Today(sealed_exempt="reads"),
        feature="watches",
        own_set="old",
    ),
    # `manage_watch_impl(action="pause")` -> `watches.pause_watch`.
    Described(
        tool=ToolDecl(
            "pause_watch",
            "Pause a watch.",
            OpDecl("write", "pause_watch", NOT_UNDOABLE, destination="target"),
        ),
        family="watches",
        today=Today(sealed_exempt="scheduled"),
        feature="watches",
        own_set="old",
    ),
    # `preview_watch_edit_impl`: builds the before and after and saves nothing.
    Described(
        tool=ToolDecl(
            "preview_watch_edit",
            "Show what a change to a watch would do, without changing it.",
            OpDecl("read", "preview_watch_edit"),
        ),
        family="watches",
        today=Today(sealed_exempt="reads"),
        feature="watches",
    ),
    # `manage_watch_impl(action="resume")` -> `watches.resume_watch`. The arguments name
    # only the watch: a resumed callback watch lets whoever holds its link wake it again,
    # so the call is read as opening access.
    Described(
        tool=ToolDecl(
            "resume_watch",
            "Start a paused watch again.",
            OpDecl("write", "resume_watch", NOT_UNDOABLE, destination="target", opens_access=True),
        ),
        family="watches",
        today=Today(
            confirming="watch_id", card="watch", skip="watch_approval", sealed_exempt="scheduled"
        ),
        feature="watches",
    ),
    # `rotate_watch_impl`: `watches.rotate_signing_key` replaces the key, and
    # `private_key_delivery` DMs the new one to the owner.
    Described(
        tool=ToolDecl(
            "rotate_watch_key",
            "Replace the secret that proves a watch's incoming events are real, and send the new "
            "one privately to its owner.",
            OpDecl("write", "rotate_watch_key", NOT_UNDOABLE, destination="target"),
        ),
        family="watches",
        today=Today(confirming="watch_id", card="watch", sealed_exempt="scheduled"),
        feature="watches",
    ),
    Described(
        tool=ToolDecl(
            "show_watch",
            "Show one watch: where it reports, what it checks and when it ends.",
            OpDecl("read", "show_watch"),
        ),
        family="watches",
        today=Today(sealed_exempt="reads"),
        feature="watches",
        own_set="old",
    ),
    # `update_watch_impl` -> `watches.update_watch`.
    Described(
        tool=ToolDecl(
            "update_watch",
            "Change a watch in place, as its preview showed.",
            OpDecl("write", "update_watch", NOT_UNDOABLE, destination="target"),
        ),
        family="watches",
        today=Today(confirming="expected_revision", card="watch", sealed_exempt="scheduled"),
        feature="watches",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
