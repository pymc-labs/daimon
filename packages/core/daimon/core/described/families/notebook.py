"""The tools `daimon.adapters.mcp.tools.notebook` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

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


_NOTEBOOK: Final = OpDecl(
    "publish", "create_notebook_upload_url", NOT_UNDOABLE, destination="anyone", opens_access=True
)
"""`notebooks.upload.create_notebook_upload` mints a one-time upload link; the notebook it
publishes is served at a link whose token is its only key. `editable=True` serves the code
editor, which runs any code on the notebook host for whoever holds the link, so the call
can open access."""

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
            _NOTEBOOK,
        ),
        family="notebook",
        today=Today(publish=True, sealed_exempt="live"),
        rule="owner",
        owner_feature=OWNER_FEATURE,
        samples=({"slug": "q3-forecast"}, {}),
        feature="notebooks",
        own_set="old",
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
