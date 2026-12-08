"""The tools `daimon.adapters.mcp.tools.my_data` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "list_my_data",
        "remove_my_data",
    }
)
"""Every tool of this family, as the built servers register them."""


_MEMORY: Final = OpDecl("write", "remove_my_data_memory", NOT_UNDOABLE, destination="target")
_ACCOUNT: Final = OpDecl("configure", "remove_my_data_account", NOT_UNDOABLE, destination="target")
_SIGN_IN: Final = OpDecl("configure", "remove_my_data_sign_in", NOT_UNDOABLE, destination="target")
_CODING_KEY: Final = OpDecl(
    "configure", "remove_my_data_coding_key", NOT_UNDOABLE, destination="target"
)


def remove_part(args: Args) -> str:
    """`remove_my_data` branches on `kind`: `microsoft` and `slack` are a connected account,
    `mcp` a sign-in. No telling is `memory`, the one that deletes what cannot come back."""
    match args.get("kind"):
        case "microsoft" | "slack":
            return "account"
        case "mcp":
            return "sign_in"
        case "coding_key":
            return "coding_key"
        case _:
            return "memory"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "list_my_data",
            "List what Daimon keeps for you: connected accounts, sign-ins and memory per agent.",
            OpDecl("read", "list_my_data"),
        ),
        family="my_data",
        today=Today(sealed_exempt="reads"),
    ),
    # `_forget_impl` -> `profile.forget_personal_memory` (deletes memory records);
    # `_disconnect_impl` -> `profile.disconnect_token` or `profile.disconnect_mcp_sign_in`;
    # `revoke_coding_key` (tools/agent_coding_keys.py) -> `coding_keys.revoke_*`.
    Described(
        tool=ToolDecl(
            "remove_my_data",
            "Remove something Daimon keeps for you: memory, an account, a sign-in or the key a "
            "coding app uses.",
            _MEMORY,
        ),
        family="my_data",
        today=Today(confirming="kind", card="carded", sealed_exempt="own"),
        parts=(
            Part("memory", _MEMORY),
            Part("account", _ACCOUNT),
            Part("sign_in", _SIGN_IN),
            Part("coding_key", _CODING_KEY),
        ),
        pick=remove_part,
        samples=(
            {"kind": "memory", "agent_id": "a"},
            {"kind": "microsoft"},
            {"kind": "slack"},
            {"kind": "mcp", "agent_id": "a", "key": "https://example.com/mcp"},
            {"kind": "coding_key", "key": "k"},
            {},
        ),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
