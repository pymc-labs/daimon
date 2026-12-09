"""The tools `daimon.adapters.mcp.tools.publish` registers."""

from collections.abc import Mapping
from dataclasses import replace
from types import MappingProxyType
from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.families.notebook import (
    EDITABLE_NOTEBOOK,
    NOTEBOOK,
    OWNER_FEATURE,
    notebook_part,
)
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "delete_report",
        "publish",
        "publish_report",
    }
)
"""Every tool of this family, as the built servers register them."""


_REPLACED: Final[frozenset[str]] = frozenset(
    {"publish_report", "create_notebook_upload_url", "create_attachment_upload_url"}
)
"""The older tools `publish` replaces (`own_tools.REPLACED_BY["publish"]`)."""

_PUBLISHED_PARTS: Final[Mapping[str, str]] = MappingProxyType(
    {
        "report": "publish_report",
        "notebook": "create_notebook_upload_url",
        "attachment": "create_attachment_upload_url",
    }
)
"""The older tool each `what` of `publish` stands for (`own_tools.PUBLISHED_PARTS`)."""

# `reports.publish.publish_report` derives a reader variant of the answering agent, mints
# it a token billed to the workspace, and the report host mints one `?k=` link per named
# reader (apps/report-host admin.py). The link is checked by its token alone, so whoever
# holds it reads the report and asks the agent questions: the call opens access. The
# older tool and the `report` part of `publish` share the op, as their codes agree.
_PUBLISH_REPORT: Final = OpDecl(
    "publish", "publish_report", NOT_UNDOABLE, destination="anyone", opens_access=True
)
# `notebook_upload` and `attachment_upload` (tools/notebook.py), as the older tools: a
# read-only notebook or blog can be taken down by its maker's Undo, an editable one cannot.
_PUBLISH_NOTEBOOK: Final = replace(NOTEBOOK, code="publish_notebook")
_PUBLISH_EDITABLE_NOTEBOOK: Final = replace(EDITABLE_NOTEBOOK, code="publish_editable_notebook")
_PUBLISH_ATTACHMENT: Final = OpDecl(
    "publish", "publish_attachment", NOT_UNDOABLE, destination="anyone", opens_access=True
)


def publish_part(args: Args) -> str:
    """`publish_for` branches on `what`, and a notebook on `editable` as the older tool does.
    No telling is `report`, the part that opens access."""
    match args.get("what"):
        case "notebook":
            return notebook_part(args)
        case "attachment":
            return "attachment"
        case _:
            return "report"


def publish_old_names(args: Args) -> frozenset[str]:
    """The older tool the `what` names (`_PUBLISHED_PARTS`); with no known `what`, any of
    them (`_REPLACED`)."""
    what = args.get("what")
    old = _PUBLISHED_PARTS.get(what) if isinstance(what, str) else None
    return frozenset({old}) if old else _REPLACED


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_delete_report_impl` -> `reports.publish.delete_report`: revokes the report's token
    # and removes it from the host, so every link stops working.
    Described(
        tool=ToolDecl(
            "delete_report",
            "Take down a report you published, so its links stop working.",
            OpDecl("write", "delete_report", NOT_UNDOABLE, destination="target"),
        ),
        family="publish",
        today=Today(sealed_exempt="live"),
        feature="report_publish",
    ),
    Described(
        tool=ToolDecl(
            "publish",
            "Publish a report, a notebook or a data file at a link anyone who has it can open.",
            _PUBLISH_REPORT,
        ),
        family="publish",
        today=Today(publish=True, sealed_exempt="live"),
        # A notebook and a file in one ask as the older tools do; a report keeps today's rule.
        owner_feature=OWNER_FEATURE,
        parts=(
            Part("report", _PUBLISH_REPORT),
            Part("notebook", _PUBLISH_NOTEBOOK, rule="owner"),
            Part("editable_notebook", _PUBLISH_EDITABLE_NOTEBOOK, rule="owner"),
            Part("attachment", _PUBLISH_ATTACHMENT, rule="owner"),
        ),
        pick=publish_part,
        old_names=publish_old_names,
        samples=(
            {"what": "report", "slug": "s", "title": "t", "recipients": [], "cap_usd": 1.0},
            {"what": "notebook", "slug": "s"},
            {"what": "notebook", "slug": "s", "editable": True},
            {"what": "attachment", "slug": "s", "name": "data.csv"},
            {"slug": "s"},
        ),
        own_set="new",
        replaces=_REPLACED,
        revision=2,
    ),
    Described(
        tool=ToolDecl(
            "publish_report",
            "Publish a report with a link for each reader, to read it and ask an agent about it.",
            _PUBLISH_REPORT,
        ),
        family="publish",
        today=Today(publish=True, sealed_exempt="live"),
        feature="report_publish",
        own_set="old",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
