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


async def test_the_resume_tool_says_its_batch_size() -> None:
    """The tool's description names the service's batch size, so the two cannot drift."""
    from unittest.mock import MagicMock

    from daimon.adapters.mcp.tools.lead_intake import register_lead_intake_tools
    from daimon.core.lead_intake_service import RESUME_BATCH
    from fastmcp import FastMCP

    probe = FastMCP(name="probe")
    register_lead_intake_tools(probe, MagicMock())
    resume = next(t for t in await probe.list_tools() if t.name == "lead_intake_resume")
    assert f"up to {RESUME_BATCH} pending records" in (resume.description or "")


def test_a_read_receipt_proves_one_step_read_one_mail() -> None:
    """A real receipt from another step or for another mail proves nothing, and the
    failures that end a step are told apart from those that pass."""
    import uuid
    from types import SimpleNamespace
    from typing import cast

    from cryptography.fernet import Fernet, MultiFernet
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools.lead_intake import (
        _read_it,  # pyright: ignore[reportPrivateUsage]
        _read_receipt,  # pyright: ignore[reportPrivateUsage]
    )

    runtime = cast(McpRuntime, SimpleNamespace(fernet=MultiFernet([Fernet(Fernet.generate_key())])))
    step, other_step = uuid.uuid4(), uuid.uuid4()
    receipt = _read_receipt(runtime, step, "mail-a")
    assert _read_it(runtime, receipt, step, "mail-a")
    assert not _read_it(runtime, receipt, other_step, "mail-a"), "another step's"
    assert not _read_it(runtime, receipt, step, "mail-b"), "another mail's"
    assert not _read_it(runtime, _read_receipt(runtime, other_step, "mail-a"), step, "mail-a")
    stranger = cast(
        McpRuntime, SimpleNamespace(fernet=MultiFernet([Fernet(Fernet.generate_key())]))
    )
    assert not _read_it(stranger, receipt, step, "mail-a"), "sealed by this server only"


def test_only_a_rule_refusal_is_lasting() -> None:
    """A Discord or Gmail outage asks for another try; a rule's refusal ends a decide step."""
    from types import SimpleNamespace

    import discord
    import httpx
    from daimon.adapters.mcp.tools.lead_intake import DestinationRefused
    from daimon.core.lead_intake_access import LeadReadDenied
    from daimon.core.lead_intake_service import failure_code, lasting_refusal

    outage = discord.DiscordServerError(
        SimpleNamespace(status=503, reason="Service Unavailable"), "down"
    )
    assert failure_code(outage) == "provider_http_503", "Discord's status is read too"
    request = httpx.Request("GET", "https://gmail.googleapis.com/")
    limited = httpx.HTTPStatusError("slow", request=request, response=httpx.Response(429))
    passing = [
        outage,
        limited,
        httpx.ConnectError("x"),
        TimeoutError(),
        ValueError("membership_unavailable"),
    ]
    lasting = [
        LeadReadDenied("sales_queue_read_denied"),
        DestinationRefused("missing send_messages permission"),
        ValueError("actor_account_revoked"),
    ]
    assert not any(lasting_refusal(e) for e in passing)
    assert all(lasting_refusal(e) for e in lasting)
