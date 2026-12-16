"""A tool check that could not be made now, as opposed to a refusal."""

from daimon.core.lead_intake_service import FailedForNow
from fastmcp.exceptions import ToolError


class ToolFailedForNow(ToolError, FailedForNow):
    """A `ToolError` to the tool layer; to lead intake, a failure another try may pass
    (`lead_intake_service.passing_failure`), never a rule's refusal."""
