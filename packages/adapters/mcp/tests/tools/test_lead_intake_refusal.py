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


def test_only_what_passes_asks_for_another_try() -> None:
    """A Discord or Gmail outage, the network, or a check that failed for now asks a decide
    step to try again; anything else (a rule, a revoked token, a removed bot, an error that
    happens every time) would fail every try. Discord's codes never read as a gone mail."""
    from types import SimpleNamespace

    import aiohttp
    import asyncpg
    import discord
    import httpx
    from daimon.adapters.mcp.tools._channel_policy import (
        _AUDIENCE_UNREADABLE_MSG,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.adapters.mcp.tools.lead_intake import DestinationRefused, destination_refusal
    from daimon.core.lead_intake_access import LeadReadDenied
    from daimon.core.lead_intake_service import access_refusal, failure_code, passing_failure
    from fastmcp.exceptions import ToolError
    from sqlalchemy.exc import DBAPIError

    def http(status: int) -> httpx.HTTPStatusError:
        request = httpx.Request("GET", "https://gmail.googleapis.com/")
        return httpx.HTTPStatusError("x", request=request, response=httpx.Response(status))

    def discord_error(kind: type[discord.HTTPException], status: int) -> discord.HTTPException:
        return kind(SimpleNamespace(status=status, reason="x"), "x")

    outage = discord_error(discord.DiscordServerError, 503)
    assert failure_code(outage) == "discord_http_503"
    assert failure_code(discord_error(discord.NotFound, 404)) == "discord_http_404", "not mail"
    assert failure_code(http(404)) == "provider_http_404"
    assert failure_code(ToolError("caller is not a member of this guild")) == "discord_not_member"
    passing = [
        outage,
        http(429),
        http(502),
        httpx.ConnectError("x"),
        TimeoutError(),
        ToolError("membership_unavailable"),
        destination_refusal(ToolError(_AUDIENCE_UNREADABLE_MSG)),
    ]
    passing += [
        aiohttp.ClientConnectorDNSError(
            SimpleNamespace(ssl=None, host="discord.com", port=443), OSError(-3, "again")
        ),
        aiohttp.ServerDisconnectedError(),
    ]
    token = httpx.Request("POST", "https://oauth2.googleapis.com/token")
    revoked = httpx.HTTPStatusError("x", request=token, response=httpx.Response(400))
    access = [
        revoked,
        ToolError("caller is not a member of this guild"),
        http(401),
        http(403),
        discord_error(discord.Forbidden, 403),
        LeadReadDenied("sales_queue_read_denied"),
        DestinationRefused("missing send_messages permission"),
    ]
    lost = asyncpg.exceptions.ConnectionDoesNotExistError("closed")
    passing.append(DBAPIError("insert", {}, lost))
    # As SQLAlchemy's asyncpg adapter raises them: Postgres's code kept on the adapter, the
    # driver's error as its cause.
    deadlock = type("Error", (Exception,), {"sqlstate": "40P01"})("deadlock detected")
    passing.append(DBAPIError("insert", {}, deadlock))
    adapted = type("InterfaceError", (Exception,), {})("connection closed")
    adapted.__cause__ = lost
    passing.append(DBAPIError("insert", {}, adapted))
    for code in ("57P01", "53300"):  # a server shutting down, too many connections
        passing.append(DBAPIError("insert", {}, type("Error", (Exception,), {"sqlstate": code})()))
    passing.append(asyncpg.exceptions.DeadlockDetectedError("raw, not wrapped"))
    misuse = asyncpg.exceptions.InterfaceError("the server expects 2 arguments, 1 was passed")
    violation = type("Error", (Exception,), {"sqlstate": "08P01"})("protocol violation")
    violation.__cause__ = asyncpg.exceptions.ProtocolViolationError("bad bind")
    other = [
        DBAPIError("insert", {}, misuse),
        DBAPIError("insert", {}, violation),
        asyncpg.exceptions.ProtocolViolationError("raw, not wrapped"),
        DBAPIError("insert", {}, type("Error", (Exception,), {"sqlstate": "23505"})("duplicate")),
        ValueError("source_before_activation"),
        httpx.LocalProtocolError("bad header"),
        KeyError("x"),
    ]
    assert [passing_failure(e) for e in passing] == [True] * len(passing)
    assert [passing_failure(e) for e in access + other] == [False] * len(access + other)
    # Only a refusal about who may act asks an admin to check access.
    assert [access_refusal(e) for e in access] == [True] * len(access)
    assert [access_refusal(e) for e in other] == [False] * len(other)


def test_both_paths_share_the_database_rule_but_one_interface_error_rule() -> None:
    """One rule (`db_transient.database_failure_passes`) for both paths: a pool timeout and
    a deadlock pass on both, a protocol violation on neither. The deliberate
    difference: the turn path counts every SQLAlchemy InterfaceError as busy, since a chat
    turn is retried by a person; lead intake counts only a lost connection, since a decide
    step would otherwise loop on asyncpg's misuse errors until its turn ran out."""
    import asyncpg
    from daimon.core.channel_backend import transient_failure
    from daimon.core.lead_intake_service import passing_failure
    from sqlalchemy.exc import InterfaceError
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    pool = PoolTimeoutError("pool exhausted")
    assert transient_failure(pool) and passing_failure(pool), "a full pool, on both"
    # The turn path reads a raw driver error's code too (lead intake's cases are above).
    assert transient_failure(asyncpg.exceptions.DeadlockDetectedError("raw"))
    assert not transient_failure(asyncpg.exceptions.ProtocolViolationError("raw"))
    misuse = InterfaceError("insert", {}, asyncpg.exceptions.InterfaceError("2 arguments"))
    assert transient_failure(misuse) and not passing_failure(misuse)
