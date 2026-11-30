"""Which destination write-check errors close a route, and which only failed for now."""


def test_only_a_refusal_of_the_channel_closes_a_route() -> None:
    from daimon.adapters.mcp.tools._channel_policy import (
        _AUDIENCE_UNREADABLE_MSG,  # pyright: ignore[reportPrivateUsage]
        _RUNS_IN_SEND_MSG,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.adapters.mcp.tools.lead_intake import destination_refusal
    from fastmcp.exceptions import ToolError

    unread = destination_refusal(ToolError(_AUDIENCE_UNREADABLE_MSG))
    rule = destination_refusal(ToolError(_RUNS_IN_SEND_MSG))
    missing = destination_refusal(ToolError("missing send_messages permission"))
    assert not isinstance(unread, PermissionError), "failed for now: try again"
    assert isinstance(rule, PermissionError) and isinstance(missing, PermissionError)
    assert isinstance(rule, ToolError) and str(rule) == _RUNS_IN_SEND_MSG
