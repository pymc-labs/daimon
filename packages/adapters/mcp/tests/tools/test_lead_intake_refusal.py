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


def test_every_non_provider_mail_gone_code_survives_failure_code() -> None:
    from daimon.adapters.mcp.tools.lead_intake import (
        _MAIL_GONE,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.lead_intake_service import failure_code

    expected = {
        "mail_already_settled",
        "message_mismatch",
        "source_identity_mismatch",
        "unexpired_discovery_required",
    }
    assert {code for code in _MAIL_GONE if not code.startswith("provider_http_")} == expected
    for code in sorted(expected):
        assert failure_code(ValueError(code)) == code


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


#: Where lead intake's refusals are raised: the tools, and the core they call.
_REFUSING_MODULES = (
    "daimon.adapters.mcp.tools.lead_intake",
    "daimon.core.lead_intake",
    "daimon.core.lead_intake_access",
    "daimon.core.lead_intake_service",
    "daimon.core.lead_intake_workflow",
    "daimon.core.stores.lead_intake",
)
#: The errors a refusal is raised as, by name.
_REFUSALS_RAISED = frozenset(
    {
        "ToolError",
        "ToolFailedForNow",
        "DestinationRefused",
        "PermissionError",
        "LeadReadDenied",
        "ValueError",
        "SubmitRefused",
    }
)


def _refusal_codes() -> set[str]:
    """Every refusal code lead intake raises, read from its source: the text of each error
    above raised with a literal, a module constant or an f-string (its fixed start, with a
    sample end), and each code its tables name."""
    import ast
    import importlib
    import inspect

    from daimon.core import lead_intake_service

    codes: set[str] = set()
    for name in _REFUSING_MODULES:
        module = importlib.import_module(name)
        for node in ast.walk(ast.parse(inspect.getsource(module))):
            if not (isinstance(node, ast.Call) and node.args):
                continue
            func = node.func
            called = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
            if called not in _REFUSALS_RAISED:
                continue
            arg = node.args[0]
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                codes.add(arg.value)
            elif isinstance(arg, ast.Name) and isinstance(getattr(module, arg.id, None), str):
                codes.add(getattr(module, arg.id))
            elif isinstance(arg, ast.JoinedStr) and isinstance(arg.values[0], ast.Constant):
                codes.add(f"{arg.values[0].value}denied")
    codes |= lead_intake_service._KNOWN_CODES  # pyright: ignore[reportPrivateUsage]
    codes |= set(lead_intake_service._REFUSALS)  # pyright: ignore[reportPrivateUsage]
    return {c for c in codes if lead_intake_service.refusal_words(c) is not None}


async def test_no_lead_intake_refusal_code_reaches_the_model() -> None:
    """Every refusal code lead intake raises, however it is raised, reaches the model as
    words: its own sentence where a person can act on it, else a safe general one. Text that
    is not a code passes as it is."""
    import pytest
    from daimon.adapters.mcp.tools.lead_intake import (
        _in_words,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.lead_intake_service import (
        _REFUSALS,  # pyright: ignore[reportPrivateUsage]
        READ_RULE_REFUSED,
        REFUSED_OTHERWISE,
        failure_code,
    )
    from daimon.core.lead_intake_workflow import WORKFLOW_REFUSED
    from fastmcp.exceptions import ToolError

    codes = _refusal_codes()
    # A code failure_code makes of an error it does not know, as a submit says it.
    codes.add(failure_code(LookupError("x")))
    for named in (WORKFLOW_REFUSED, "actor_account_revoked", "lead_read_denied"):
        assert named in codes, f"found from the source: {named}"
    assert len(codes) >= 40, sorted(codes)
    for code in sorted(codes):
        for kind in (ToolError, PermissionError, ValueError):
            with pytest.raises(ToolError) as refused:
                async with _in_words():
                    raise kind(code)
            said = str(refused.value)
            general = READ_RULE_REFUSED if code.startswith("lead_read_") else REFUSED_OTHERWISE
            assert code not in said and said == _REFUSALS.get(code, general), said
    for words, resolves in (
        (_REFUSALS[WORKFLOW_REFUSED], "stop here"),
        (_REFUSALS["lead_intake_agent_or_tenant_mismatch"], "ask an admin"),
        (_REFUSALS["actor_account_revoked"], "ask an admin"),
        (REFUSED_OTHERWISE, "ask an admin"),
    ):
        assert resolves in words.lower(), words
    with pytest.raises(ToolError, match=r"^Read this mail first\.$"):
        async with _in_words():
            raise ToolError("Read this mail first.")


def test_every_lead_intake_tool_says_its_refusals_in_words() -> None:
    """Every tool `register_lead_intake_tools` registers runs inside `_in_words`, read from
    its source, so a tool added later cannot let a code through."""
    import ast
    import inspect

    from daimon.adapters.mcp.tools import lead_intake

    register = next(
        node
        for node in ast.walk(ast.parse(inspect.getsource(lead_intake)))
        if isinstance(node, ast.FunctionDef) and node.name == "register_lead_intake_tools"
    )
    tools = [node for node in register.body if isinstance(node, ast.AsyncFunctionDef)]
    assert len(tools) >= 9, [t.name for t in tools]
    for tool in tools:
        assert "_in_words()" in ast.unparse(tool), f"{tool.name} says refusals as codes"


def test_mail_tools_declare_every_fixed_reply() -> None:
    import ast
    import inspect

    from daimon.adapters.mcp.tools import lead_intake

    def texts(node: ast.expr, assignments: dict[str, list[ast.expr]]) -> set[str]:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return {node.value}
        if isinstance(node, ast.Name):
            value = getattr(lead_intake, node.id, None)
            if isinstance(value, str):
                return {value}
            return {text for value in assignments[node.id] for text in texts(value, assignments)}
        if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
            return {text for value in node.values for text in texts(value, assignments)}
        if isinstance(node, ast.Call) and ast.unparse(node) == "refusal_words(exc.code)":
            # parse_draft raises draft_invalid when it cannot read the draft.
            reply = lead_intake.refusal_words("draft_invalid")
            assert reply == "The draft has the wrong form. Send it as the tool describes."
            return {reply}
        if isinstance(node, ast.IfExp):
            return texts(node.body, assignments) | texts(node.orelse, assignments)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            return {
                left + right
                for left in texts(node.left, assignments)
                for right in texts(node.right, assignments)
            }
        if isinstance(node, ast.JoinedStr):
            combined = {""}
            for part in node.values:
                combined = {left + right for left in combined for right in texts(part, assignments)}
            return combined
        if (
            isinstance(node, ast.FormattedValue)
            and node.conversion == -1
            and node.format_spec is None
        ):
            return texts(node.value, assignments)
        raise AssertionError(f"Unresolved reply: {ast.unparse(node)}")

    targets = {"lead_intake_read_source", "lead_intake_decide", "_mail_args", "_GuardedMailTool"}
    found: set[str] = set()
    for target in ast.walk(ast.parse(inspect.getsource(lead_intake))):
        if not isinstance(target, (ast.AsyncFunctionDef, ast.FunctionDef, ast.ClassDef)):
            continue
        if target.name not in targets:
            continue
        found.add(target.name)
        nodes = list(ast.walk(target))
        # A name assigned more than once keeps every value it was given.
        assignments: dict[str, list[ast.expr]] = {}
        for node in nodes:
            if isinstance(node, ast.Assign):
                for name in node.targets:
                    if isinstance(name, ast.Name):
                        assignments.setdefault(name.id, []).append(node.value)

        service_refusals = {
            statement
            for node in nodes
            if isinstance(node, ast.If) and ast.unparse(node.test) == "exc.code in _DRAFT_REFUSALS"
            for statement in node.body
        }
        for node in nodes:
            if not isinstance(node, ast.Raise) or not isinstance(node.exc, ast.Call):
                continue
            if not isinstance(node.exc.func, ast.Name) or node.exc.func.id != "ToolError":
                continue
            (arg,) = node.exc.args
            if node in service_refusals and ast.unparse(arg) == "exc.sentence":
                # These service decisions use the default sentence for their refusal code.
                assert all(
                    lead_intake.SubmitRefused(code).sentence in lead_intake.MAIL_TOOL_REPLIES
                    for code in lead_intake._DRAFT_REFUSALS  # pyright: ignore[reportPrivateUsage]
                )
                continue
            if isinstance(arg, ast.Name) and arg.id == "WORKFLOW_REFUSED":
                # This is a refusal code. _in_words converts it before the filter sees it.
                assert lead_intake.WORKFLOW_REFUSED == "workflow_not_authorized"
                assert (
                    lead_intake.refusal_words("workflow_not_authorized")
                    in lead_intake.MAIL_TOOL_REPLIES
                )
                continue
            replies = texts(arg, assignments)
            assert replies and replies <= lead_intake.MAIL_TOOL_REPLIES, (target.name, replies)
    assert found == targets
