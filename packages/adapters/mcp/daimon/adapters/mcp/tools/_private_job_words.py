"""What the scheduling tools say of a private job, where it may also run on another provider."""

from __future__ import annotations

import re
from typing import Final

from daimon.core.config import Settings
from daimon.core.private_job_words import PRIVATE_JOB_CONFIRMATION
from daimon.core.provider_switch_rules import private_jobs_hosted
from fastmcp.tools.base import Tool

_TOLD: Final = "with the reply's `confirmation`, which says what the job does not read."
_EDITS: Final = (
    (f'confirm: "{PRIVATE_JOB_CONFIRMATION}"', f"confirm {_TOLD}"),
    (f'Confirm: "{PRIVATE_JOB_CONFIRMATION}"', f"Confirm {_TOLD}"),
    (
        "Its reads are mail, calendar, tasks, named document outlines, sheets, "
        "slide outlines and closed rooms;",
        "It reads what its agent's provider allows;",
    ),
    (
        "the owner's mail, calendar and tasks, named document outlines, sheets, "
        "slide outlines or closed rooms.",
        "what its agent's provider allows.",
    ),
    (
        "the owner's mail, calendar, tasks, named document outlines, sheets, "
        "slide outlines and closed rooms",
        "what its agent's provider allows",
    ),
    ("They support Managed Agents only and run unattended.", "They run unattended."),
)


def by_provider(tool: Tool, settings: Settings) -> Tool:
    """`tool` as it is, or, where private jobs are not Claude's alone, without a promise of what
    one reads: its agent's provider decides that, and the reply to the save tells it."""
    if not private_jobs_hosted(settings):
        return tool
    params = tool.parameters
    private = params["properties"].get("private", {})
    if "description" in private:
        private = {**private, "description": _edited(private["description"])}
        params = {**params, "properties": {**params["properties"], "private": private}}
    update = {"description": _edited(tool.description or ""), "parameters": params}
    return tool.model_copy(update=update)


def _edited(text: str) -> str:
    """`text` with its edits; a docstring may break a phrase over lines."""
    for old, new in _EDITS:
        text = re.sub(r"\s+".join(map(re.escape, old.split())), lambda _, new=new: new, text)
    return text
