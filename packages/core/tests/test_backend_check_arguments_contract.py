"""The switch check passes stored facts to the decisions it asks."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

DECISIONS: dict[str, tuple[str, ...]] = {
    "routine_subject": ("row",),
    "is_routine_parent_unknown": ("row",),
    "routine_fire_provider": ("session", "row", "platform", "home"),
    "routine_fire_resolution": ("session", "row", "platform", "home"),
    "admission_channel_pin": ("session", "channel", "selection_enabled"),
    "decide_turn_backend": ("session", "channel", "agent", "validate_origin", "thread"),
    "private_job_save_allowed": ("session", "row"),
    "agent_may_hold_private_job": ("session", "tenant_id", "agent_id", "agent_name"),
    "signed_pairs_for_agent": ("rt", "tenant", "agent", "session", "revisions"),
    "revision_view": ("session", "revision"),
    "provider_dm_binding_enabled": ("provider", "settings", "profile"),
    "wake_profile_supported": ("profile", "reason"),
    "watch_report_supported": ("profile",),
    "provider_pin_matches_run_agent": ("pin", "provider", "agent_id"),
    "provider_pin_allows_tools": ("pin", "provider", "agent_id", "guardrail_on"),
    "builtins_allowed": (
        "session_factory",
        "settings",
        "tenant_id",
        "platform",
        "agent_id",
        "session",
    ),
    "shell_always_on": ("profile_id",),
    "is_provider_profile": ("profile",),
    "routine_sandbox_profile": ("revision",),
    "opted_in_by_many": ("session", "rows", "platform"),
    "pinned_opt_in": ("session", "row", "platform"),
    "revision_selection": ("revision",),
    "stored_revision_selection": ("revision",),
    "require_routine_sandbox": ("profile_id", "opted_in", "refusal"),
    "require_agent_shared_thread": ("profile",),
    "plan_revision": (
        "session",
        "agent",
        "backend",
        "expected_revision",
        "operation",
        "model",
        "settings",
        "captured",
        "preview_out",
    ),
}

# These parameters are documented optional inputs that the check deliberately omits.
OMITTED: dict[str, frozenset[str]] = {
    "plan_revision": frozenset({"settings", "captured", "preview_out"}),
    "signed_pairs_for_agent": frozenset({"revisions"}),
    "decide_turn_backend": frozenset({"thread"}),
    "require_routine_sandbox": frozenset({"refusal"}),
}

# The check passes only stored values or values the live path's builders return.
BUILT_INPUTS: dict[str, frozenset[str]] = {
    # A session is supplied below; None selects the same-session read overload.
    "builtins_allowed": frozenset({"session_factory"}),
}
READ_PRODUCERS = frozenset(
    {
        "get_tenant",
        "list_routines_for_tenant",
        "find_agent_or_builtin",
        "load_backend_agent",
        "read_job_admitted_agent",
        "preview",
        "current_backend_revision",
        "plan_revision",
        "revision_selection",
        "stored_revision_selection",
        "routine_subject",
        "routine_fire_provider",
        "routine_fire_resolution",
        "admission_channel_pin",
        "decide_turn_backend",
        "channel_ref",
        "routine_scope_channel",
        "has_thread_kept_state",
        "stored_pin",
        "pinned_opt_in",
        "provider_pin_allows_tools",
        "builtins_allowed",
        "gather_job_admission",
        "admission_backend_channel",
        "fresh_dm_fire_scope",
        "read_agent_for_fire",
        "read_cached_job_facts",
        "shell_always_on",
        "routine_sandbox_profile",
    }
)


def _call_name(call: ast.Call) -> str | None:
    if isinstance(call.func, ast.Name):
        return call.func.id
    return call.func.attr if isinstance(call.func, ast.Attribute) else None


def _named_calls(
    tree: ast.Module, parents: dict[ast.AST, ast.AST], function: str | None
) -> list[tuple[str, ast.Call]]:
    aliases: dict[tuple[ast.AST | None, str], list[tuple[int, str]]] = {}
    calls: dict[ast.AST | None, list[ast.Call]] = {}
    for node in ast.walk(tree):
        scope = _scope(node, parents)
        if isinstance(node, ast.ImportFrom):
            for imported in node.names:
                if imported.asname is not None:
                    aliases.setdefault((scope, imported.asname), []).append(
                        (node.lineno, imported.name)
                    )
        elif isinstance(node, ast.Assign) and isinstance(node.value, (ast.Name, ast.Attribute)):
            name = node.value.id if isinstance(node.value, ast.Name) else node.value.attr
            for target in node.targets:
                if isinstance(target, ast.Name):
                    aliases.setdefault((scope, target.id), []).append((node.lineno, name))
        elif isinstance(node, ast.Call):
            calls.setdefault(scope, []).append(node)

    def resolve(name: str, scope: ast.AST | None, line: int) -> str:
        seen: set[str] = set()
        while name not in seen:
            seen.add(name)
            matches = [
                (position, target)
                for position, target in aliases.get((scope, name), ())
                if position < line
            ]
            if not matches and scope is not None:
                matches = aliases.get((None, name), [])
            if not matches:
                break
            line, name = max(matches)
        return name

    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    if function is None:
        pending = list(calls)
    else:
        if function not in functions:
            matches = [
                node
                for node in calls
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == function
            ]
            assert len(matches) == 1, function
            pending = matches
        else:
            pending = [functions[function]]
    visited: set[ast.AST | None] = set()
    found: list[tuple[str, ast.Call]] = []
    while pending:
        scope = pending.pop()
        if scope in visited:
            continue
        visited.add(scope)
        for call in calls.get(scope, ()):
            name = _call_name(call)
            if name is None:
                continue
            if isinstance(call.func, ast.Name):
                name = resolve(name, scope, call.lineno)
                if name in functions:
                    pending.append(functions[name])
            found.append((name, call))
    return found


def decision_calls(
    source: str,
    *,
    decisions: dict[str, tuple[str, ...]] = DECISIONS,
    function: str | None = None,
) -> list[tuple[str, ast.Call]]:
    tree = ast.parse(source)
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    return [
        (name, call) for name, call in _named_calls(tree, parents, function) if name in decisions
    ]


def _scope(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> ast.AST | None:
    cursor: ast.AST | None = node
    while cursor is not None:
        if isinstance(cursor, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return cursor
        cursor = parents.get(cursor)
    return None


def _read_value(
    node: ast.expr,
    *,
    scope: ast.AST | None,
    parents: dict[ast.AST, ast.AST],
    before: int,
    supplied_from: dict[tuple[ast.AST, str], list[tuple[ast.Call, ast.expr]]],
    seen: frozenset[tuple[ast.AST | None, str]] = frozenset(),
) -> bool:
    if isinstance(node, (ast.Attribute, ast.Await)):
        return _read_value(
            node.value,
            scope=scope,
            parents=parents,
            before=before,
            supplied_from=supplied_from,
            seen=seen,
        )
    if isinstance(node, ast.Call):
        if (
            _call_name(node) == "partial"
            and len(node.args) == 1
            and isinstance(node.args[0], ast.Name)
            and node.args[0].id == "_require_backend_origin"
            and len(node.keywords) == 1
            and node.keywords[0].arg == "agent_backends"
        ):
            return _read_value(
                node.keywords[0].value,
                scope=scope,
                parents=parents,
                before=before,
                supplied_from=supplied_from,
                seen=seen,
            )
        return _call_name(node) in READ_PRODUCERS
    if not isinstance(node, ast.Name):
        return False
    key = (scope, node.id)
    if key in seen:
        return False
    if scope is None:
        return True
    assignments: list[ast.expr] = []
    for candidate in ast.walk(scope):
        if (
            _scope(candidate, parents) is not scope
            or getattr(candidate, "lineno", before) >= before
        ):
            continue
        if isinstance(candidate, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == node.id for target in candidate.targets
        ):
            assignments.append(candidate.value)
        elif isinstance(candidate, ast.AnnAssign) and (
            isinstance(candidate.target, ast.Name) and candidate.target.id == node.id
        ):
            if candidate.value is not None:
                assignments.append(candidate.value)
        elif isinstance(candidate, ast.NamedExpr) and (
            isinstance(candidate.target, ast.Name) and candidate.target.id == node.id
        ):
            assignments.append(candidate.value)
    if not assignments:
        # A helper parameter is only as good as the value its callers supply.
        return all(
            _read_value(
                argument,
                scope=_scope(call, parents),
                parents=parents,
                before=call.lineno,
                supplied_from=supplied_from,
                seen=seen | {key},
            )
            for call, argument in supplied_from.get((scope, node.id), ())
        )
    values = [
        value
        for value in assignments
        if not (isinstance(value, ast.Constant) and value.value is None)
    ]
    return bool(values) and all(
        _read_value(
            value,
            scope=scope,
            parents=parents,
            before=before,
            supplied_from=supplied_from,
            seen=seen | {key},
        )
        for value in values
    )


def argument_violations(
    source: str,
    *,
    decisions: dict[str, tuple[str, ...]] = DECISIONS,
    omitted: dict[str, frozenset[str]] = OMITTED,
    function: str | None = None,
) -> list[str]:
    tree = ast.parse(source)
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    calls = _named_calls(tree, parents, function)
    supplied_from: dict[tuple[ast.AST, str], list[tuple[ast.Call, ast.expr]]] = {}
    for name, call in calls:
        if not isinstance(call.func, ast.Name) or (callee := functions.get(name)) is None:
            continue
        positional = (*callee.args.posonlyargs, *callee.args.args)
        supplied = {param.arg: expr for param, expr in zip(positional, call.args, strict=False)}
        supplied.update({kw.arg: kw.value for kw in call.keywords if kw.arg is not None})
        defaulted = {
            param.arg for param in positional[len(positional) - len(callee.args.defaults) :]
        } | {
            param.arg
            for param, default in zip(callee.args.kwonlyargs, callee.args.kw_defaults, strict=True)
            if default is not None
        }
        for param in defaulted - supplied.keys():
            # A default is chosen by the helper, not read and passed by its caller.
            supplied[param] = ast.Constant(value=None)
        for param, expr in supplied.items():
            supplied_from.setdefault((callee, param), []).append((call, expr))
    problems: list[str] = []
    for name, call in calls:
        if name not in decisions:
            continue
        params = decisions[name]
        supplied = set(params[: len(call.args)]) | {kw.arg for kw in call.keywords if kw.arg}
        scope = _scope(call, parents)
        arguments = [
            *(zip(params, call.args, strict=False)),
            *((kw.arg, kw.value) for kw in call.keywords),
        ]
        for parameter, value in arguments:
            if parameter in BUILT_INPUTS.get(name, frozenset()):
                continue
            if not _read_value(
                value,
                scope=scope,
                parents=parents,
                before=call.lineno,
                supplied_from=supplied_from,
            ):
                problems.append(f"{name}:{call.lineno}: argument is built in the check")
        for missing in set(params) - supplied - omitted.get(name, frozenset()):
            problems.append(f"{name}:{call.lineno}: missing {missing}")
    return problems


def test_check_decision_arguments_are_read_values() -> None:
    core = ROOT / "packages/core/daimon/core/backend_check.py"
    cli = ROOT / "packages/adapters/cli/daimon/adapters/cli/commands/agents.py"
    core_source = core.read_text()
    cli_source = cli.read_text()
    assert argument_violations(core_source) == []
    assert argument_violations(cli_source, function="agents_backend_check_command") == []
    assert sum(name == "agent_may_hold_private_job" for name, _ in decision_calls(core_source)) == 1
    assert {"builtins_allowed": frozenset({"session_factory"})} == BUILT_INPUTS
    assert "preview.setting_revision" in cli_source
    assert "preview.target_model" in cli_source
    assert "channel_backend.SET_BACKEND_OPERATION" in cli_source
    assert "_require_offered_backend_model(target, model)" in cli_source
    assert (
        "_require_offered_backend_model(target, model)"
        in cli_source[cli_source.index("async def agents_backend_change(") :]
    )


def test_admission_calls_use_saved_profiles_and_the_live_kind_arguments() -> None:
    source = (ROOT / "packages/core/daimon/core/backend_check.py").read_text()
    calls = decision_calls(source)
    shared = [call for name, call in calls if name == "require_agent_shared_thread"]
    assert len(shared) == 1
    assert not {name for name, _ in calls} & {
        "private_job_save_allowed",
        "require_routine_sandbox",
        "shell_always_on",
    }
    job_decision = {"decide_job": ("facts",)}
    assert decision_calls(source, decisions=job_decision, function="gather_job_admission")
    fire = (ROOT / "packages/core/daimon/core/fire/run.py").read_text()
    assert decision_calls(fire, decisions=job_decision, function="fire_turn")
    assert [ast.unparse(arg) for arg in shared[0].args] == ["profile"]
    assert shared[0].keywords == []
    assert "selection = revision_selection(proposed)" in source
    assert "current_selection = stored_revision_selection(context.current)" in source
    live = (ROOT / "packages/core/daimon/core/turn/prepare.py").read_text()
    assert (
        'admission.shared_owner is not None and admission.backend_revision_origin == "agent"'
        in live
    )
    assert "require_agent_shared_thread(profile)" in live


def test_job_preflight_leaves_provider_independent_gates_in_the_fire() -> None:
    # These gates stay in the live path because each does not depend on the provider.
    gates = {
        "owner_dm_open",
        "resolve_subject",
        "authorize",
        "_bot_locked_out",
        "blocked",
        "spend_block",
        "_refused_over_channel_budget",
    }
    decisions = dict.fromkeys(gates, ())
    core = ROOT / "packages/core/daimon/core"
    live = [
        *decision_calls((core / "fire/admit.py").read_text(), decisions=decisions),
        *decision_calls((core / "fire/run.py").read_text(), decisions=decisions),
    ]
    assert {name for name, _ in live} == gates
    preview = (core / "backend_check.py").read_text()
    assert decision_calls(preview, decisions=decisions, function="gather_job_admission") == []


def test_argument_scan_rejects_built_values_and_missing_defaults() -> None:
    decisions = {"decide": ("value", "mode")}
    cases = (
        "decide(value, mode=True)",
        "decide(value, mode=mode or fallback)",
        "decide(value, mode=settings.get('mode'))",
        "decide(value)",
    )
    for call in cases:
        assert argument_violations(
            f"def check():\n    {call}\n",
            decisions=decisions,
            omitted={},
        ), call
    defaulted = (
        "def decide(value, mode='default'):\n    return value\ndef check():\n    decide(value)\n"
    )
    assert argument_violations(defaulted, decisions=decisions, omitted={}, function="check") == [
        "decide:4: missing mode"
    ]
    for assignment in (
        "built = True",
        "built = value or fallback",
        "built = settings.get('value')",
        "built = value if ready else fallback",
    ):
        source = f"def check(value, fallback, settings, ready):\n    {assignment}\n    decide(built, mode)\n"
        assert any(
            "argument is built" in item
            for item in argument_violations(source, decisions=decisions, omitted={})
        ), assignment


def test_shared_reader_calls_reject_built_arguments() -> None:
    for call in (
        "private_job_save_allowed(session, row or other)",
        "agent_may_hold_private_job(session, tenant_id=tenant_id or other, agent_id=agent_id, agent_name=agent_name)",
        "signed_pairs_for_agent(rt, tenant, agent, session=session or other)",
    ):
        assert any(
            "argument is built" in problem
            for problem in argument_violations(f"def check():\n    {call}\n")
        ), call


def test_argument_scan_follows_aliases_and_helpers_reached_from_the_command() -> None:
    decisions = {"decide": ("value",)}
    for source, expected in (
        (
            "from product import decide as verdict\ndef check():\n    verdict(True)\n",
            ["decide:3: argument is built in the check"],
        ),
        (
            "def helper():\n    decide(True)\ndef check():\n    helper()\n",
            ["decide:2: argument is built in the check"],
        ),
        (
            "def helper():\n"
            "    verdict = decide\n"
            "    verdict(True)\n"
            "def router():\n"
            "    helper()\n"
            "def check():\n"
            "    router()\n",
            ["decide:3: argument is built in the check"],
        ),
        (
            "def helper(value):\n"
            "    decide(value)\n"
            "def router(value):\n"
            "    helper(value)\n"
            "def check():\n"
            "    router(True)\n",
            ["decide:2: argument is built in the check"],
        ),
        (
            "def helper(value=True):\n    decide(value)\ndef check():\n    helper()\n",
            ["decide:2: argument is built in the check"],
        ),
    ):
        assert (
            argument_violations(source, decisions=decisions, omitted={}, function="check")
            == expected
        )
