"""A workspace's own file: its groups of people and who reads each add-on's shared results.

An operator writes the file, plans it (whom each name means now, each gain and loss, a
digest), then applies it as the workspace's next revision. The applied head in Daimon's
database is the authority. Parsing, resolving, planning and applying live here, so every
caller (the `daimon workspace-file` commands now, a chat card later) follows one rule.
"""

from daimon.core.workspace_file.apply import apply_file
from daimon.core.workspace_file.export import LEAVES_OUT, NoFile, export_file
from daimon.core.workspace_file.families import FamilyOn, families_on
from daimon.core.workspace_file.lines import (
    FamilyLine,
    FileLines,
    GroupLine,
    ReaderLine,
    read_lines,
    workspace_of,
)
from daimon.core.workspace_file.model import Change, Plan, Refused, Resolved
from daimon.core.workspace_file.plan import plan_file, plan_words
from daimon.core.workspace_file.reading import (
    file_is_read,
    tenant_of,
    unread_line,
    workspace_label,
)

__all__ = [
    "LEAVES_OUT",
    "Change",
    "FamilyLine",
    "FamilyOn",
    "FileLines",
    "GroupLine",
    "NoFile",
    "Plan",
    "ReaderLine",
    "Refused",
    "Resolved",
    "apply_file",
    "export_file",
    "families_on",
    "file_is_read",
    "plan_file",
    "plan_words",
    "read_lines",
    "tenant_of",
    "unread_line",
    "workspace_label",
    "workspace_of",
]
