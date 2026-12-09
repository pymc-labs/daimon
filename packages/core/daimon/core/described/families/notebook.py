"""The tools `daimon.adapters.mcp.tools.notebook` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl, UndoDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_attachment_upload_url",
        "create_notebook_upload_url",
        "delete_notebook",
        "list_notebooks",
    }
)
"""Every tool of this family, as the built servers register them."""

OWNER_FEATURE: Final = "notebook_approval"
"""The feature whose On puts publishing a notebook, or a file in one, on the owner's rule."""


NOTEBOOK: Final = OpDecl(
    "publish", "create_notebook_upload_url", UndoDecl("take_down"), destination="anyone",
    opens_access=True,
)  # fmt: skip
"""`notebooks.upload.create_notebook_upload` mints a one-time upload link; the read-only
notebook or blog it publishes is served at a link whose token is its only key. A person's
publication is journaled with the link's id (`take_down.record_publication`), and their Undo
takes it down while it is still the version that link published. A routine's or a key's has
no person to journal it and no Undo."""

EDITABLE_NOTEBOOK: Final = OpDecl(
    "publish", "create_editable_notebook", NOT_UNDOABLE, destination="anyone", opens_access=True
)
"""`editable=True` serves the code editor, which runs any code on the notebook host for
whoever holds the link. It is not journaled and has no Undo."""


def notebook_part(args: Args) -> str:
    """`notebook_upload` journals only a read-only publication: `editable` picks the editor."""
    return "editable_notebook" if args.get("editable") else "notebook"


_ATTACHMENT: Final = OpDecl(
    "publish", "create_attachment_upload_url", NOT_UNDOABLE, destination="anyone", opens_access=True
)
"""`notebooks.upload.create_attachment_upload` mints a one-time upload link for a data file
put beside a published notebook, which whoever holds the notebook's link reaches."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "create_attachment_upload_url",
            "Add a data file to a published notebook, for anyone who has its link.",
            _ATTACHMENT,
        ),
        family="notebook",
        today=Today(publish=True, sealed_exempt="live"),
        rule="owner",
        owner_feature=OWNER_FEATURE,
        samples=({"slug": "q3-forecast", "name": "posterior.nc"},),
        feature="notebooks",
        own_set="old",
    ),
    Described(
        tool=ToolDecl(
            "create_notebook_upload_url",
            "Publish a notebook at a link that anyone who has it can open.",
            NOTEBOOK,
        ),
        family="notebook",
        today=Today(publish=True, sealed_exempt="live"),
        rule="owner",
        owner_feature=OWNER_FEATURE,
        parts=(
            Part("notebook", NOTEBOOK, rule="owner"),
            Part("editable_notebook", EDITABLE_NOTEBOOK, rule="owner"),
        ),
        pick=notebook_part,
        samples=({"slug": "q3-forecast"}, {}, {"slug": "q3-forecast", "editable": True}),
        feature="notebooks",
        own_set="old",
        revision=2,
    ),
    # `_delete_notebook_impl` -> `notebooks.publish.delete_notebook` removes it from the host.
    Described(
        tool=ToolDecl(
            "delete_notebook",
            "Take down a notebook you published.",
            OpDecl("write", "delete_notebook", NOT_UNDOABLE, destination="target"),
        ),
        family="notebook",
        today=Today(sealed_exempt="live"),
        feature="notebooks",
    ),
    Described(
        tool=ToolDecl(
            "list_notebooks",
            "List the notebooks you have published.",
            OpDecl("read", "list_notebooks"),
        ),
        family="notebook",
        today=Today(sealed_exempt="reads"),
        feature="notebooks",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
