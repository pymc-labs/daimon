"""The tools `daimon.adapters.mcp.tools.thread_model` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "set_thread_model",
    }
)
"""Every tool of this family, as the built servers register them."""

_MOVE = OpDecl(
    "configure", "set_thread_model_move", NOT_UNDOABLE, destination="target", opens_access=True
)


def _pick_thread_model(args: Args) -> str:
    """`revision` is the confirming call that moves the conversation to another provider
    (`provider_move_applies`, `confirming=revision is not None`). Without it a pick either
    previews a move, which changes nothing, or applies within the provider; which one depends
    on the provider the agent runs on now (`moves_conversation`), which the arguments cannot
    show, so it is read as the stricter of the two, the change within the provider. The
    preview is therefore no part of its own. `model="default"` clears the conversation's
    own choice at once, which can return it to the agent's provider: a move."""
    if args.get("revision") is not None or args.get("model") == "default":
        return "move"
    return "same_provider"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "set_thread_model",
            "Run this conversation on another model, or with more or less reasoning, when asked.",
            _MOVE,
        ),
        family="thread_model",
        today=Today(confirming="revision", card="provider_move"),
        parts=(
            Part(
                "same_provider",
                OpDecl(
                    "configure",
                    "set_thread_model_same_provider",
                    NOT_UNDOABLE,
                    destination="target",
                ),
            ),
            Part("move", _MOVE),
        ),
        pick=_pick_thread_model,
        samples=(
            {"model": "opus"},
            {"effort": "high"},
            {"model": "default"},
            {"model": "openai:gpt-6"},
            {"model": "openai:gpt-6", "revision": 7},
            {},
        ),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
