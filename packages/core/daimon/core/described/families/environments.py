"""The tools `daimon.adapters.mcp.tools.environments` registers."""

from collections.abc import Mapping
from typing import Final, TypeGuard

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_environment",
        "create_environment",
        "get_environment",
        "list_environments",
        "update_environment",
    }
)
"""Every tool of this family, as the built servers register them."""


_UPDATE_NETWORK = OpDecl(
    "configure",
    "update_environment_network",
    NOT_UNDOABLE,
    destination="target",
    opens_access=True,
)


def _is_mapping(value: object) -> TypeGuard[Mapping[object, object]]:
    return isinstance(value, Mapping)


def _pick_update_environment(args: Args) -> str:
    """A `config` whose `networking` is unrestricted, or limited with hosts allowed, can open
    the network (`opens_network`). Limited networking with no host allowed only closes it,
    and any other patch (packages, description) leaves it alone. A `config` or a
    `networking` the arguments do not show as a mapping cannot tell, so it is read as the
    network."""
    config = args.get("config")
    if config is None:
        return "other"
    if not _is_mapping(config):
        return "network"
    networking = config.get("networking")
    if networking is None:
        return "other"
    if not _is_mapping(networking):
        return "network"
    limited = networking.get("type") == "limited" and not networking.get("allowed_hosts")
    return "other" if limited else "network"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "archive_environment",
            "Delete an environment; channels that used it go back to the usual one.",
            OpDecl(
                "configure",
                "archive_environment",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="environments",
    ),
    Described(
        tool=ToolDecl(
            "create_environment",
            "Create a new environment, with its packages, that channels can later use.",
            OpDecl("configure", "create_environment", NOT_UNDOABLE, destination="target"),
        ),
        family="environments",
        today=Today(sealed_exempt="new"),
    ),
    Described(
        tool=ToolDecl(
            "get_environment",
            "Show one environment's name, description and when it was made.",
            OpDecl("read", "get_environment"),
        ),
        family="environments",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_environments",
            "List the environments agents can work in.",
            OpDecl("read", "list_environments"),
        ),
        family="environments",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "update_environment",
            "Change an environment's packages, description or internet access.",
            _UPDATE_NETWORK,
        ),
        family="environments",
        today=Today(sealed_exempt="new"),
        parts=(
            Part(
                "other",
                OpDecl("configure", "update_environment_other", NOT_UNDOABLE, destination="target"),
            ),
            Part("network", _UPDATE_NETWORK),
        ),
        pick=_pick_update_environment,
        samples=(
            {"description": "Data tools"},
            {"config": {"packages": {"pip": ["numpy"]}}},
            {"config": {"networking": {"type": "unrestricted"}}},
            {"config": {"networking": {"type": "limited"}}},
            {"config": {"networking": {"type": "limited", "allowed_hosts": ["example.com"]}}},
            {"config": "unreadable"},
        ),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
