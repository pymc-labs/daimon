"""The tools `daimon.adapters.mcp.tools.media` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "attach",
        "create_file_upload_url",
        "fetch_youtube_transcript",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `stage_file_upload` -> `file_uploads.create_upload`: a file slot and its one-time
    # upload link. Whoever holds the link may upload the file (`uploads.py` checks the token,
    # not who sends it), so the call opens access.
    Described(
        tool=ToolDecl(
            "attach",
            "Get a one-time link to upload a file Daimon will post.",
            OpDecl("write", "attach", NOT_UNDOABLE, destination="target", opens_access=True),
        ),
        family="media",
        today=Today(sealed_exempt="live"),
        own_set="new",
        replaces=frozenset({"create_file_upload_url"}),
    ),
    # `stage_file_upload`, as for `attach`.
    Described(
        tool=ToolDecl(
            "create_file_upload_url",
            "Get a one-time link to upload a file to post or pass on.",
            OpDecl(
                "write",
                "create_file_upload_url",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="media",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    # `YouTubeService.extract_transcript`, then the spend is recorded.
    Described(
        tool=ToolDecl(
            "fetch_youtube_transcript",
            "Get the transcript of a public YouTube video.",
            OpDecl("read", "fetch_youtube_transcript"),
        ),
        family="media",
        today=Today(sealed_exempt="reads"),
        feature="media",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
