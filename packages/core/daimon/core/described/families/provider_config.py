"""The tools `daimon.adapters.mcp.tools.provider_config` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "request_channel_pin",
        "request_channel_pin_clear",
        "request_provider_allowlist",
    }
)
"""Every tool of this family, as the built servers register them."""

_PIN_CONFIRM = OpDecl(
    "configure",
    "request_channel_pin_confirm",
    NOT_UNDOABLE,
    destination="target",
    opens_access=True,
)
_PIN_CLEAR_CONFIRM = OpDecl(
    "configure",
    "request_channel_pin_clear_confirm",
    NOT_UNDOABLE,
    destination="target",
    opens_access=True,
)
_ALLOWLIST_CONFIRM = OpDecl(
    "configure",
    "request_provider_allowlist_confirm",
    NOT_UNDOABLE,
    destination="target",
    opens_access=True,
)


def _pick_preview_digest(args: Args) -> str:
    """Without `preview_digest` the call only previews; with it the change is saved."""
    return "preview" if args.get("preview_digest") is None else "confirm"


_SAMPLES: Final[tuple[Args, ...]] = (
    {},
    {"expected_revision": 3, "preview_digest": "abc"},
    {"preview_digest": None},
)

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "request_channel_pin",
            "Make every agent in this channel answer on one company's model, after an admin "
            "confirms.",
            _PIN_CONFIRM,
        ),
        family="provider_config",
        today=Today(confirming="preview_digest", card="provider_setting"),
        parts=(
            Part("preview", OpDecl("read", "request_channel_pin_preview")),
            Part("confirm", _PIN_CONFIRM),
        ),
        pick=_pick_preview_digest,
        samples=_SAMPLES,
    ),
    Described(
        tool=ToolDecl(
            "request_channel_pin_clear",
            "Let each agent in this channel use its own model again, after an admin confirms.",
            _PIN_CLEAR_CONFIRM,
        ),
        family="provider_config",
        today=Today(confirming="preview_digest", card="provider_setting"),
        parts=(
            Part("preview", OpDecl("read", "request_channel_pin_clear_preview")),
            Part("confirm", _PIN_CLEAR_CONFIRM),
        ),
        pick=_pick_preview_digest,
        samples=_SAMPLES,
    ),
    Described(
        tool=ToolDecl(
            "request_provider_allowlist",
            "Choose which model companies this team may use, after an admin confirms.",
            _ALLOWLIST_CONFIRM,
        ),
        family="provider_config",
        today=Today(
            confirming="preview_digest",
            card="provider_setting",
            sealed_exempt=("tenant"),
        ),
        parts=(
            Part("preview", OpDecl("read", "request_provider_allowlist_preview")),
            Part("confirm", _ALLOWLIST_CONFIRM),
        ),
        pick=_pick_preview_digest,
        samples=_SAMPLES,
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
