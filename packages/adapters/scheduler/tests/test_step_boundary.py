"""Every step the scheduler tick awaits sits behind one shared failure boundary.

`_run_loops` ends all loops when one loop raises, so a database error inside any
sweep would stop routine dispatch until a restart. `scheduler_step` is the shared
boundary; the contract test fails when a step in `tick` or the `--once` sequence
lacks it and is not in the allow-list. A step handed over through `functools.partial`
(each staged switch's loop) is checked in the module that defines it.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import random
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import anthropic
import asyncpg
import httpx
import pytest
import structlog.testing
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.scheduler import main as scheduler_main
from daimon.adapters.scheduler import staged
from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.adapters.scheduler.main import (
    _close_github_app_sessions,  # pyright: ignore[reportPrivateUsage]  # boundary behaviour test
    _refresh_github_app_sessions,  # pyright: ignore[reportPrivateUsage]  # boundary behaviour test
    _run_loops,  # pyright: ignore[reportPrivateUsage]  # loop-level test
    _run_one_tick_step,  # pyright: ignore[reportPrivateUsage]  # boundary behaviour test
    _sweep_github_app_tokens,  # pyright: ignore[reportPrivateUsage]  # boundary behaviour test
    _sweep_pending_files,  # pyright: ignore[reportPrivateUsage]  # boundary behaviour test
    _sweep_write_proofs,  # pyright: ignore[reportPrivateUsage]  # boundary behaviour test
)
from daimon.adapters.scheduler.workflows import loops as workflow_loops
from daimon.core._models import GitHubIssuedToken
from daimon.core.config import Settings
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores import github_issued_tokens
from daimon.core.stores.github_issued_tokens import IssuedToken, select_stale_tokens
from daimon.core.turn.ceiling import TURN_CEILING_S
from daimon.testing.factories import make_tenant
from daimon.testing.github_api import GitHubUsers
from sqlalchemy import text, update
from sqlalchemy.exc import PendingRollbackError, ProgrammingError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import SessionTransaction

ALLOWED_UNGUARDED = {
    "_check_lock_session": "Loss of the scheduler's own session must stop every loop",
    "_sweep_erasure": "Handles discovery and exchange failures locally",
    "_sweep_write_proofs": "Handles discovery and candidate failures locally",
}


def _call_name(call: ast.Call) -> str:
    """`name` for a plain call, source text such as `obj.method` for an attribute call."""
    return ast.unparse(call.func)


def _called_names(nodes: list[ast.AST]) -> list[str]:
    """Functions awaited, or called inside a lambda, under `nodes`."""
    names: list[str] = []
    for root in nodes:
        for node in ast.walk(root):
            if isinstance(node, ast.Await) and isinstance(node.value, ast.Call):
                names.append(_call_name(node.value))
            elif isinstance(node, ast.Lambda):
                names.extend(
                    _call_name(inner)
                    for inner in ast.walk(node.body)
                    if isinstance(inner, ast.Call)
                )
    return names


def tick_step_names(source: str) -> set[str]:
    """Steps run by the `--once` path and by every callable passed to `_run_loops`.

    A callback can be a lambda, a name, a `functools.partial`, or an expression holding
    them. A name that resolves to a function nested in the entrypoint (such as `tick`) is
    searched for its steps. A name that resolves to a module-level function is itself a
    step, and so is the function a `functools.partial` wraps (`staged.run_staged_loop`).
    """
    tree = ast.parse(source)
    module_level = {n.name for n in tree.body if isinstance(n, ast.AsyncFunctionDef)}
    nested = {
        n.name: n
        for n in ast.walk(tree)
        if isinstance(n, ast.AsyncFunctionDef) and n.name not in module_level
    }
    scopes: list[ast.AST] = []
    direct: set[str] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.If)
            and isinstance(node.test, ast.Attribute)
            and node.test.attr == "once"
        ):
            scopes.extend(node.body)
        if isinstance(node, ast.Call) and _call_name(node) == "_run_loops":
            for keyword in node.keywords:
                for inner in ast.walk(keyword.value):
                    if isinstance(inner, ast.Lambda):
                        scopes.append(inner)
                    elif isinstance(inner, ast.Name) and inner.id in nested:
                        scopes.append(nested[inner.id])
                    elif isinstance(inner, ast.Name) and inner.id in module_level:
                        direct.add(inner.id)
                    elif (
                        isinstance(inner, ast.Call)
                        and _call_name(inner) in ("functools.partial", "partial")
                        and inner.args
                    ):
                        direct.add(ast.unparse(inner.args[0]))
    return set(_called_names(scopes)) | direct


def once_step_names(source: str) -> set[str]:
    """Steps run by the `--once` path alone."""
    return set(
        _called_names(
            [
                inner
                for node in ast.walk(ast.parse(source))
                if isinstance(node, ast.If)
                and isinstance(node.test, ast.Attribute)
                and node.test.attr == "once"
                for inner in node.body
            ]
        )
    )


def _guarded(source: str) -> set[str]:
    """The module-level functions of `source` that carry `@scheduler_step`."""
    return {
        node.name
        for node in ast.parse(source).body
        if isinstance(node, ast.AsyncFunctionDef)
        and any(isinstance(d, ast.Name) and d.id == "scheduler_step" for d in node.decorator_list)
    }


def _module_source(name: str) -> str | None:
    """The source of the module `main` imports by `name` (`staged`); None when `name` is
    not one (a local object such as `long_jobs`)."""
    module = getattr(scheduler_main, name, None)
    return Path(inspect.getfile(module)).read_text() if isinstance(module, ModuleType) else None


def unguarded_steps(source: str, modules: dict[str, str] | None = None) -> set[str]:
    """Steps that neither carry `@scheduler_step` nor sit in the allow-list. A step named
    `module.function` is checked in that module's source: `modules[module]`, else the
    module `main` imports by that name."""
    guarded = _guarded(source)
    for step in tick_step_names(source):
        module, dot, function = step.partition(".")
        if dot and "." not in function:
            text = (modules or {}).get(module) or _module_source(module)
            if text is not None and function in _guarded(text):
                guarded.add(step)
    return tick_step_names(source) - guarded - set(ALLOWED_UNGUARDED)


def _main_source() -> str:
    return Path(inspect.getfile(scheduler_main)).read_text()


def test_every_tick_step_is_behind_the_shared_boundary() -> None:
    steps = tick_step_names(_main_source())
    assert len(steps) >= 20, f"the parser found too few steps: {sorted(steps)}"
    assert "_sweep_github_app_tokens" in steps
    assert unguarded_steps(_main_source()) == set()


def test_every_workflow_loop_step_is_behind_the_shared_boundary() -> None:
    tree = ast.parse(Path(inspect.getfile(workflow_loops)).read_text())
    guarded = {
        n.name
        for n in tree.body
        if isinstance(n, ast.AsyncFunctionDef)
        and any(isinstance(d, ast.Name) and d.id == "scheduler_step" for d in n.decorator_list)
    }
    steps = {f.__name__ for f in workflow_loops.STEPS.values()}
    assert len(steps) == 7 and steps <= guarded, f"unguarded loop steps: {steps - guarded}"
    assert {"_workflow_loops", "_workflows_once"} <= tick_step_names(_main_source()), "registered"


def test_a_workflows_steps_actions_and_waits_can_ask_the_workspaces_connections() -> None:
    """Without them a step cannot tell what a tool does that a server lists per person."""
    given = {
        name: "given"
        in [ast.unparse(arg) for arg in (*call.args, *(k.value for k in call.keywords))]
        for call in ast.walk(ast.parse(_main_source()))
        if isinstance(call, ast.Call)
        and (name := _call_name(call)) in ("AgentStepExecutor", "McpToolClient", "McpPollClient")
    }
    assert given == dict.fromkeys(("AgentStepExecutor", "McpToolClient", "McpPollClient"), True)


def test_every_staged_loop_is_behind_the_shared_boundary() -> None:
    """Each staged switch's loop runs through `functools.partial(staged.run_staged_loop, ...)`;
    the contract follows the partial to `staged`, and flags it when its boundary is gone."""
    assert "staged.run_staged_loop" in tick_step_names(_main_source())
    staged_source = Path(inspect.getfile(staged)).read_text()
    marker = "@scheduler_step\nasync def run_staged_loop("
    assert marker in staged_source
    removed = staged_source.replace(marker, "async def run_staged_loop(", 1)
    assert unguarded_steps(_main_source(), {"staged": removed}) == {"staged.run_staged_loop"}


def test_allow_list_has_no_stale_entries() -> None:
    assert set(ALLOWED_UNGUARDED) <= tick_step_names(_main_source())


def test_contract_covers_run_one_tick_and_the_loop_callbacks() -> None:
    source = _main_source()
    steps = tick_step_names(source)
    assert {
        "_run_one_tick_step",
        "_sweep_compute",
        "_sweep_erasure",
        "_sweep_privacy_deletes",
        "_sweep_selfhosted_catalogs",
    } <= steps
    assert "_sweep_erasure" in once_step_names(source)
    assert "run_one_tick" not in steps


def test_one_tick_runs_every_pass_of_the_loop() -> None:
    """`--once` runs the passes the loop runs, each loop's by its one-pass form. It moves no
    servers, as each run would look at every agent again: a turn moves its own agent's."""
    one_pass = {"_workflow_loops": "_workflows_once"}
    loop = {one_pass.get(step, step) for step in tick_step_names(_main_source())}
    assert loop - once_step_names(_main_source()) == {"server_move.move_servers"}


def test_dispatch_shares_its_loop_with_no_other_step() -> None:
    """A routine found more than 15 minutes late is skipped, so a slow sweep behind
    dispatch makes routines miss their slots."""
    ticks = [
        node
        for node in ast.walk(ast.parse(_main_source()))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "tick"
    ]
    assert [_called_names([tick]) for tick in ticks] == [
        ["_check_lock_session", "_run_one_tick_step"]
    ]


def test_contract_flags_a_named_unguarded_callback() -> None:
    source = _main_source().replace(
        "compute_sweep=lambda: _sweep_compute(compute),",
        "compute_sweep=extra_loop,",
        1,
    )
    source = source.replace(
        "        async def privacy_sweep() -> None:",
        "        async def extra_loop() -> None:\n            await _new_cleanup()\n\n"
        "        async def privacy_sweep() -> None:",
        1,
    )
    source += "\n\nasync def _new_cleanup() -> None:\n    return None\n"
    assert unguarded_steps(source) == {"_new_cleanup"}


def test_contract_flags_an_attribute_call_in_tick() -> None:
    source = _main_source().replace(
        "            await _sweep_long_jobs(long_jobs)\n            await _drain_pending_usage(",
        "            await long_jobs.cleanup()\n            await _drain_pending_usage(",
        1,
    )
    assert unguarded_steps(source) == {"long_jobs.cleanup"}


def test_contract_flags_a_new_unguarded_step() -> None:
    source = _main_source()
    marker = "\n                    await _sweep_github_app_tokens(sm, fernet=push_resync_fernet)\n"
    assert marker in source
    added = source.replace(marker, marker + "                    await _sweep_new_thing(sm)\n", 1)
    added += "\n\nasync def _sweep_new_thing(sm: object) -> None:\n    return None\n"
    assert unguarded_steps(added) == {"_sweep_new_thing"}


def test_contract_flags_a_step_whose_decorator_was_removed() -> None:
    source = _main_source().replace(
        "@scheduler_step\nasync def _sweep_github_app_tokens(",
        "async def _sweep_github_app_tokens(",
        1,
    )
    assert unguarded_steps(source) == {"_sweep_github_app_tokens"}


async def test_github_app_token_sweep_logs_a_database_error_instead_of_raising(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    with (
        patch.object(
            scheduler_main,
            "select_stale_tokens",
            AsyncMock(side_effect=PoolTimeoutError("sample pool timeout")),
        ),
        structlog.testing.capture_logs() as logs,
    ):
        await _sweep_github_app_tokens(db_session_factory, fernet=fernet)
    assert [e["event"] for e in logs] == ["scheduler.step.failed"]
    assert logs[0]["step"] == "_sweep_github_app_tokens"


async def test_pending_file_sweep_logs_a_database_error_instead_of_raising(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    with (
        patch.object(
            scheduler_main,
            "sweep_pending_file_deletes",
            AsyncMock(side_effect=PoolTimeoutError("sample pool timeout")),
        ),
        structlog.testing.capture_logs() as logs,
    ):
        await _sweep_pending_files(MagicMock(), db_session_factory)
    assert [e["event"] for e in logs] == ["scheduler.step.failed"]


async def test_github_app_session_steps_log_a_database_error_instead_of_raising(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    with (
        patch.object(
            scheduler_main,
            "list_live_app_sessions",
            AsyncMock(side_effect=PoolTimeoutError("sample pool timeout")),
        ),
        patch.object(
            scheduler_main,
            "list_closed_app_sessions",
            AsyncMock(side_effect=PoolTimeoutError("sample pool timeout")),
        ),
        structlog.testing.capture_logs() as logs,
    ):
        await _refresh_github_app_sessions(
            MagicMock(), db_session_factory, settings=MagicMock(spec=Settings), fernet=fernet
        )
        await _close_github_app_sessions(MagicMock(), db_session_factory, fernet=fernet)
    assert [e["step"] for e in logs] == [
        "_refresh_github_app_sessions",
        "_close_github_app_sessions",
    ]


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("bug"),
        PermissionError("bug"),
        ConnectionRefusedError("bug"),
        OSError("bug: multiple address attempts"),
        asyncpg.CannotConnectNowError("bug"),
    ],
)
async def test_scheduler_step_does_not_hide_other_errors(error: Exception) -> None:
    @scheduler_step
    async def broken() -> None:
        raise error

    with pytest.raises(type(error), match="bug"):
        await broken()


@pytest.mark.parametrize(
    "error",
    [
        ProgrammingError("SELECT", None, Exception("sample database bug")),
        PermissionError("sample database bug"),
        FileNotFoundError("sample database bug"),
        OSError("sample database bug"),
    ],
    ids=["sql-programming", "permission", "missing-file", "unclassified-os-error"],
)
async def test_proof_sweep_propagates_discovery_errors(
    db_session_factory: async_sessionmaker[AsyncSession], error: Exception
) -> None:
    with (
        patch.object(scheduler_main, "database_clock", AsyncMock(side_effect=error)),
        pytest.raises(type(error), match="sample database bug") as raised,
    ):
        await _sweep_write_proofs(db_session_factory)
    assert raised.value is error


@pytest.mark.parametrize("step", ["tokens", "mapped", "mcp", "close"])
async def test_a_stop_ends_a_github_session_pass_between_two_sessions(
    monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    """The session in hand finishes; the next one is not started."""
    entered: list[str] = []

    @contextlib.asynccontextmanager
    async def fence(sm: object, session_id: str, *, check: bool) -> AsyncIterator[None]:
        entered.append(session_id)
        yield

    def rows(name: str) -> AsyncMock:
        found = [
            SimpleNamespace(
                session_id=f"{name}-{n}",
                token_id=f"{name}-{n}",
                # A running turn, so the mapped pass enters each session.
                mapping=SimpleNamespace(ma_session_id=f"{name}-{n}", active_turn_message_id="turn"),
                expires_at=None,
                last_expires_at=None,
            )
            for n in (1, 2)
        ]

        async def listed(*_: object, session_id: str | None = None, **__: object) -> list[Any]:
            return found if name == step and session_id is None else []

        return AsyncMock(side_effect=listed)

    for attribute, value in {
        "session_mutation_fence": fence,
        "close_expired_tokens": AsyncMock(return_value=0),
        "select_stale_tokens": rows("tokens"),
        "select_abandoned_pending_tokens": AsyncMock(return_value=[]),
        "select_due_superseded_tokens": AsyncMock(return_value=[]),
        "recheck_token_revoke_due": AsyncMock(return_value=None),
        "list_live_app_sessions": rows("mapped"),
        "list_live_app_session_ids": AsyncMock(return_value=set()),
        "list_live_mcp_app_sessions": rows("mcp"),
        "list_closed_app_sessions": rows("close"),
        "closed_app_session_for_id": AsyncMock(return_value=None),
    }.items():
        monkeypatch.setattr(scheduler_main, attribute, value)

    async def run(stopping: Callable[[], bool]) -> list[str]:
        entered.clear()
        sm: Any = MagicMock()
        fernet = MultiFernet([Fernet(Fernet.generate_key())])
        if step == "tokens":
            await _sweep_github_app_tokens(sm, fernet=fernet, stopping=stopping)
        elif step == "close":
            await _close_github_app_sessions(MagicMock(), sm, fernet=fernet, stopping=stopping)
        else:
            await _refresh_github_app_sessions(
                MagicMock(), sm, settings=MagicMock(), fernet=fernet, stopping=stopping
            )
        return list(entered)

    assert await run(lambda: False) == [f"{step}-1", f"{step}-2"]
    assert await run(lambda: bool(entered)) == [f"{step}-1"]


@pytest.mark.parametrize(
    "error",
    [
        PoolTimeoutError("sample pool timeout"),
        anthropic.APIConnectionError(request=httpx.Request("GET", "https://example.invalid")),
        httpx.ConnectError("sample upstream refusal"),
    ],
    ids=["sqlalchemy", "anthropic", "httpx"],
)
async def test_a_failing_step_does_not_stop_the_next_tick(error: Exception) -> None:
    stop = asyncio.Event()
    ticks = 0

    @scheduler_step
    async def failing_sweep() -> None:
        raise error

    async def tick() -> None:
        nonlocal ticks
        ticks += 1
        await failing_sweep()
        if ticks == 3:
            stop.set()

    noop: Callable[[], Awaitable[None]] = AsyncMock()
    async with asyncio.timeout(5):
        await _run_loops(
            tick=tick,
            housekeeping=noop,
            github_sessions=noop,
            privacy_sweep=noop,
            compute_sweep=noop,
            compute_task_poll=noop,
            usage_sweep=None,
            interval_s=0,
            stop_event=stop,
        )
    assert ticks == 3


async def test_a_busy_session_defers_its_revocation_and_the_loops_go_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The wait for one session's lock runs out; the next token is still revoked."""
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    for name in ("busy", "free"):
        token = await github_issued_tokens.create_pending(
            db_session,
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            session_id=f"session-{name}",
            installation_id=77,
            repo_ids=[1],
            permissions={"contents": "write"},
            grant_versions={"grant:1": 1, "authorization:1": 1},
            expires_at=now + timedelta(minutes=55),
            requester_account_id=None,
        )
        await db_session.execute(
            update(GitHubIssuedToken)
            .where(GitHubIssuedToken.token_id == token.token_id)
            .values(status="delivered", encrypted_token=encrypt_token(fernet, f"token-{name}"))
        )
    await db_session.commit()

    async def busy_first(session: AsyncSession) -> list[IssuedToken]:
        return sorted(await select_stale_tokens(session), key=lambda row: row.session_id)

    monkeypatch.setattr(scheduler_main, "select_stale_tokens", busy_first)
    revoked: list[str] = []

    github = GitHubUsers(logins={}, installations={}, permissions={})

    async def edge(_self: Any, request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            revoked.append(request.headers["authorization"].removeprefix("Bearer "))
        return await httpx.MockTransport(github).handle_async_request(request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", edge)

    # The first refusal takes the clock past the lock's whole wait.
    loop = asyncio.get_running_loop()
    clock, late = loop.time, [0.0]
    monkeypatch.setattr(loop, "time", lambda: clock() + late[0])

    def wait_runs_out(_low: float, _high: float) -> float:
        late[0] = TURN_CEILING_S + 1
        return 0.0

    monkeypatch.setattr(random, "uniform", wait_runs_out)
    stop = asyncio.Event()
    after_pass: list[list[str]] = []
    holder = await db_nullpool_engine.connect()

    async def github_sessions() -> None:
        await _sweep_github_app_tokens(db_session_factory, fernet=fernet)
        after_pass.append(list(revoked))
        await holder.rollback()
        if len(after_pass) == 2:
            stop.set()

    noop: Callable[[], Awaitable[None]] = AsyncMock()
    try:
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": "session_mutation:session-busy"},
        )
        with structlog.testing.capture_logs() as logs:
            await _run_loops(
                tick=noop,
                housekeeping=noop,
                github_sessions=github_sessions,
                privacy_sweep=noop,
                compute_sweep=noop,
                compute_task_poll=noop,
                usage_sweep=None,
                interval_s=0,
                stop_event=stop,
            )
    finally:
        await holder.close()

    assert after_pass == [["token-free"], ["token-free", "token-busy"]]
    assert [
        (entry["log_level"], entry["session_id"])
        for entry in logs
        if entry["event"] == "scheduler.github_token_revoke.deferred"
    ] == [("warning", "session-busy")]


async def test_run_one_tick_step_contains_a_failed_transaction_at_commit(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`run_one_tick` opens its transaction outside its own catches."""

    def commit_fails(self: SessionTransaction, *args: object, **kwargs: object) -> None:
        raise PendingRollbackError("sample transaction needs a rollback")

    with (
        patch.object(SessionTransaction, "commit", commit_fails),
        structlog.testing.capture_logs() as logs,
    ):
        await _run_one_tick_step(
            now=datetime.now(UTC),
            sm=db_session_factory,
            fire=AsyncMock(),
            max_age=timedelta(minutes=5),
            max_concurrent_fires=1,
            dispatch_timeout_s=5.0,
        )
    assert [e["event"] for e in logs if e["log_level"] == "error"] == ["scheduler.step.failed"]
    assert logs[-1]["step"] == "_run_one_tick_step"
